# Baseline indexes

These are the variable-length KV adaptations used in the Vernier experiments.
Each directory contains a driver and the corresponding index implementation.
The [shared code](common/) provides the RDMA backends, trace replay and validation.

| Selector | Index | Replay driver | Installed executable |
| --- | --- | --- | --- |
| `dart` | [DART](DART/) | [Driver](DART/src/dart_trace_driver.cc) | `test_dart` |
| `smart` | [SMART](SMART/) | [Driver](SMART/src/smart_trace_driver.cc) | `test_smart_rdma_replay_trace` |
| `chime` | [CHIME](CHIME/) | [Driver](CHIME/src/chime_trace_driver.cc) | `test_chime_rdma_replay_trace` |
| `deft` | [Deft](Deft/) | [Driver](Deft/src/deft_trace_driver.cc) | `test_deft_trace` |

## Build from the repository root

Use the [Vernier client prerequisites](../README.md#build-and-check-locally).
The four baseline executables use one memory node (MN) and eight compute
nodes (CNs). They do not require a DPU or DOCA.

```bash
CXX=clang++-19 cmake -S baselines -B build-baselines -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build-baselines -j 4
cmake --install build-baselines --prefix "$PWD/install"
./baselines/compare.sh --help
```

## Replay the same inputs

1. Build Vernier's trace generator and run [`./run.sh traces`](../docs/cluster.md)
   once. Reuse the same `TRACE_ROOT` for all indexes. Each CN needs its own
   numbered shard under both `load/` and the selected workload directory.
   Set `VERNIER_WORKLOAD` and, for points, `VERNIER_COROUTINES` exactly as for
   Vernier. All profiles default to four coroutines per thread. Use fresh
   traces for the optional single-coroutine A–D runs. The comparison profiles
   use 8-byte values.
2. Install or copy the binaries to each machine. Set `PREFIX` if the installation
   is outside `$PWD/install`. Use a dedicated test network. Set `MN_ADDR` to
   the memory node's IPv4 address and set `RDMA_IFACE` and `GID_INDEX` for
   port 1 on each host. Use matching `MN_PORT` and `MR_ID` if overriding them.
3. Choose one selector from the table. For DART, start the MN in a separate
   terminal with `./baselines/compare.sh dart mn`. Allow 160 GiB for registered
   memory plus space for the OS. Wait for the server to listen.
4. On every CN set a distinct `CN_ID` from 0 to 7, set `CPU_START` to the first
   of 16 available cores and use the same fresh positive integer `RUN_EPOCH`.
   Start `./baselines/compare.sh dart cn` on all eight CNs. Match the trace
   coroutine count on all eight CNs. Keep the MN running until all clients exit.
5. Verify the results below, then stop that index's memory server. Start a fresh
   server and use a new epoch for the next index. Vernier uses its own
   [MN, DPU and CN launch sequence](../docs/cluster.md).

## Check the run

Require an `official_e_complete` line with `status=PASS` from each CN.
Sum the client operation counts and compare them against the
[workload table](../README.md#choose-an-experiment). Check that the
final number of keys equals the initial 100 million plus any online
inserts. Full-size runs verify the final records. The per-query reference
oracle runs only on small traces.
