# Running Vernier

[Build the client first](../README.md#build-and-check-locally). Run the
commands below from the repository root. Each invocation of [run.sh](../run.sh)
starts one local role. Use a dedicated network and a fresh shell without
inherited `DMINDEX_*` variables.

## 1. Check the hardware and configuration

| Role | Resources | Environment variables |
| --- | --- | --- |
| 8 compute nodes (CNs) | 16 threads per CN, 1 or 4 coroutines per thread | `CN_ID` (0–7), `CPU_START` (first assigned core), `RDMA_IFACE` (Linux interface name), `GID_INDEX` |
| 1 memory node (MN) | 160 GiB of registered memory (256 GiB for V256), CPU 2, `mlx5_0` port 1 | `MN_PCI` (host-side PCI address), `GID_INDEX`, `EXPORT_ROOT` |
| 1 attached BlueField-3 | Arm cores 3–10 by default, 128 RC connections | `DPU_PCI` (DMA device), `DPU_ROOT`, optionally `DPU_CPUS` |

Set the same fresh positive integer `RUN_EPOCH` on all nodes. Set `MN_ADDR`
on the MN and CNs, and `DPU_ADDR` on the DPU and CNs. Use reachable IPv4
addresses. The MN advertises `MN_ADDR` and listens on all local IPv4
interfaces. Limit access to the test network. If overriding `MN_PORT`,
`DPU_PORT`, or `MR_ID`, use matching values on both sides.

Check [the MN device selection](../src/mn/art_host.cc) and
[the DPU service](../src/dpu/service.inc) before building. The DPU uses
PF `mlx5_0`, SF `mlx5_2`, and GID index 1 for its network resources.
`DPU_PCI` selects the DMA device. Adapt the device settings to your host
if they differ. On each CN, the interface must match the selected GID on port 1.

The default [workload profile](../bench/workloads.sh) sets a 32 KiB Base, a 4 KiB
Bi-Delta with 2-byte summaries, 16 MiB for upper routing and 64 MiB for
metadata per CN. The 80 MiB content budget includes DS prefixes. The
100 MiB total cap in `direct`, `hot-base` and `full` also covers cache tables,
record positions and any replica directories.
Both replica modes use 384 MiB for Base frames of up to 16 records each.
`full` also uses 256 MiB for Delta replicas with a 250 ms refresh period.
`hot-base` serves Delta from the MN.

## 2. Build the server and replica service

Install the NVIDIA DOCA SDK with its DMA and DPA samples, Meson, Ninja, the
RDMA development libraries, and LZ4. The build uses the DOCA sample layout
under `/opt/mellanox/doca`. Keep generated SDK files and memory descriptors
in private directories outside this repository.

On the MN, set `WORK` to a private build directory and `EXPORT_ROOT` to an
existing private directory for descriptors. Set `ART_HOST` to the absolute
`filename` of the `vernier_mn` target shown by Meson.

```bash
meson setup "$WORK/mn" src/mn
meson compile -C "$WORK/mn" vernier_mn
meson introspect "$WORK/mn" --targets
```

On the DPU, use a fresh private `WORK` directory. Set `DPA_SERVICE` to
the absolute `filename` of the `dpa_delta_service` target.

```bash
project=$(python3 src/dpu/stage_sdk.py "$WORK/sdk")
meson setup "$WORK/service" "$project"
meson compile -C "$WORK/service" dpa_delta_service
meson introspect "$WORK/service" --targets
```

For an optional offline test of replica publication and refresh on an x86
host with DOCA, install pkg-config and liblz4-dev, reconfigure the host
build with `-DVERNIER_TEST_DOCA=ON`, rebuild, and run CTest. This adds
the `vernier.replica` test.

## 3. Generate the streams

Set the same workload, mode and value width on each host. Use a new trace
directory for each workload and coroutine count. The scan modes can share
one set of files. Allow at least 4 GiB of disk and 1,024 open file descriptors.

```bash
export VERNIER_WORKLOAD=scan10
export TRACE_ROOT="$PWD/traces/$VERNIER_WORKLOAD"
mkdir -p "$PWD/traces"
./run.sh traces
```

Copy the generated manifests, counts and each CN's shard to the corresponding
host. Keep the directory structure. For example, CN 3 reads
`load/cn_3/` and `scan10/cn_3/`. The scan-only projections distribute the
remaining operations across the four coroutines of the original worker.
Keep `source-counts.txt` with each projection. A mixed run uses the original
operation ordinal to assign each request. The 8-byte input streams also
drive wider scan runs. The client constructs and checks the selected
value width.

Point workloads A, B and C use Zipfian keys. A mixes reads and updates
equally, B uses 95% reads and 5% updates, and C uses only reads. D uses
95% reads and 5% inserts with a latest distribution. A D stream can access
its own earlier inserts. All workloads default to four coroutines per thread.
To run a single coroutine for A–D, set `VERNIER_COROUTINES=1` before generating
the point traces and on every host.

## 4. Start the roles

Set a fresh `RUN_EPOCH` for each run. Use distinct `CN_ID` values from 0
through 7. For `basic`, `li-e0`, `loc` and `direct`, start `./run.sh mn`, wait
for the MN to be ready, then run `./run.sh cn` concurrently on the eight
CNs. These modes skip the DPU steps.

For `hot-base` and `full`, follow the steps below.

1. Prepare a private directory on the DPU with
   `mkdir -m 700 "$DPU_ROOT/$RUN_EPOCH"`. On the MN start `./run.sh mn`.
2. When `$EXPORT_ROOT/$RUN_EPOCH/export.ready` appears on the MN, copy
   `export.bin` and `buffer.info` securely from that directory into the DPU
   epoch directory. These files grant access to live memory. Never publish
   them. The MN waits 90 seconds for the acknowledgement in the next step.
3. Start `./run.sh dpu` on the DPU. After the service reports
   `DPA_NATIVE_READY` and creates `$DPU_ROOT/$RUN_EPOCH/server.ready`, run
   `touch "$EXPORT_ROOT/$RUN_EPOCH/dpu.ready"` on the MN.
4. Once the MN reports `MN ready`, start `./run.sh cn` concurrently on all
   eight CNs. The DPU waits up to 180 seconds for each connection. The MN
   has a 30-minute service lifetime.

## 5. Check the result

Require `art_ycsbe_complete status=PASS` on all eight clients. Check the
aggregate counts against the [workload table](../README.md#choose-an-experiment).
Each CN reports 100 million final keys plus any online inserts.
Full-size runs check the initial and final key-value contents. The exact
per-scan oracle is limited to small inputs.

Save each client's combined output as `cn0.log` through `cn7.log`, and
collect the eight logs from one epoch in a directory. Then run

```bash
python3 bench/summarize.py /path/to/run/cn[0-7].log
```

Gzip-compressed logs with the `.gz` extension also work. Use one workload
and epoch per invocation. The script checks all eight client IDs, timing
windows, operation counts and verification results.

| CSV columns | Interpretation |
| --- | --- |
| `load_Mops`, `run_Mops` | Millions of operations per second in each timed phase. A scan counts as one operation, independent of its length. |
| `scan_p99_us`, `get_p99_us`, `write_p99_us` | Pooled p99 in microseconds across samples from all clients. The write metric covers updates in A/B and inserts in D/E. An absent operation has a blank entry. |
| `load_READ_B_op`, `load_WRITE_B_op`, `load_WQE_op` | RDMA READ bytes, WRITE bytes and total data WQEs per initial insertion. WQEs count reads, writes and atomics. |
| `load_published`, `load_paired_published` | Successful two-ended publications and the subset that issued the candidate read together with the reservation. These are counts, excluding retried attempts. Modes without these counters leave the fields blank. |
| `READ_WQE_op`, `directory_READ_op` | MN and replica data reads per online operation, with DPU directory reads reported separately. |
| `total_READ_B_op`, `directory_B_op` | Online READ bytes per operation, including the DPU directory. The second column gives the directory portion alone. |
| `load_MN_wait_batches_op`, `MN_wait_batches_op` | MN wait stages per operation during LOAD and online replay. Several requests can share a stage. |

The per-area columns follow [the IO purpose counters](../include/storage/tree_group_io.h).
For example, `load_base_B_op` measures Base reads during LOAD, while
`base_B_op` includes both primary and replica Base data during replay.
`meta_B_op` counts the leaf directory. A combined Base and Delta read
is charged once to `coalesced_B_op`. The denominator for E50 includes inserts.

For throughput use the total operation count divided by the largest
`phase_operation_wall_s` across clients. Read `phase_timing phase=load`
for LOAD and `phase_timing phase=ycsbe` for the online interval. Only
use windows marked `timed=1`. The query phase prints `L=0` because each
scan request carries its own length. The isolated LOAD publishes summaries
with WRITE before the global barrier. Online writes use a masked CAS.

For both replica modes, let the DPU exit after all 128 connections complete. Check
`NATIVE_SHARED_CLEANUP_PASS` and `scan-result.json` for `PASS` and 128
completed connections. After all CNs finish, stop the MN with SIGINT and
check `ART_HOST_CLEANUP_PASS`. Remove the private descriptors for that epoch.
