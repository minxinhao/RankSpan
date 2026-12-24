# Vernier

**Fine-Grained Position-Guided Range Indexing for Disaggregated Memory**

Vernier stores sorted records in a Base and appends updates to a Delta.
A key's position counts the Base keys smaller than it. The same position
guides the search for the first record, filters updates before a scan and
identifies the data to read from primary memory or a DPU replica.

## Paper and implementation

| Section | Implementation |
| --- | --- |
| §4.1 Leaf storage | [Extent layout](include/extent/art_ra_wire.h) and [read and write paths](src/extent/art_ra_reader.cc) |
| §4.2 Base | [Branch encoding](src/locator/subtree_bits.inc) and [locator](src/locator/paired_range.inc) |
| §4.3 Delta | [Position bounds](src/delta/rank_bounds.cc), [two-ended append](include/delta/bi_delta_live.h) and [read planning](src/delta/read_plan.cc) |
| §4.4 Replicas | [Base compression](src/dpu/arm_base_build.cc) and [Delta clustering](include/delta/bi_delta_replica.h) |
| §5 Evaluation | [Workloads](bench/workloads.sh) and [DART, SMART, CHIME and Deft](baselines/) |

## Build and check locally

Use x86-64 Linux with Clang 19, C++20, CMake 3.20 or newer, Ninja, libibverbs,
libnuma, and oneTBB. The following commands build the client and run the
offline checks without a memory server, an RDMA network, or a DPU.

```bash
# Ubuntu 24.04
sudo apt-get install clang-19 cmake ninja-build libibverbs-dev libnuma-dev libtbb-dev
CXX=clang++-19 cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 4
ctest --test-dir build --output-on-failure
cmake --install build --prefix "$PWD/install"
./run.sh plan
```

Expect seven native and profile checks plus one log parser test when
Python 3 is available. The `native_plan` line should include `wire_version=3`.
The message `execution disabled` confirms that no benchmark was started.
See [test/](test/) for the wire-format, locator, model, and optional replica checks.

## Choose an experiment

The default is Scan10 with 100 million YCSB keys and 8-byte values.
`plan` checks the configuration locally. Cluster runs use eight compute
nodes with 16 threads each and one memory node. The two replica modes
also use an attached BlueField-3.

| `VERNIER_WORKLOAD` | Operations after LOAD | Coroutines per thread |
| --- | --- | ---: |
| `scan1`, `scan5`, `scan10`, `scan50`, `scan100` | 95,004,371 scans of the specified length | 4 |
| `e50` | 95,004,371 scans of length 50 and 4,995,629 inserts | 4 |
| `A`, `B`, `C`, `D` | 100 million point operations | 4 by default, 1 optional |

The pure scans share E50's starting keys. The generator drops the inserts
without redrawing the queries. The benchmark times LOAD separately from
the online phase and excludes verification from both.

```bash
VERNIER_WORKLOAD=scan100 VERNIER_MODE=hot-base ./run.sh plan
VERNIER_WORKLOAD=scan1 VERNIER_MODE=li-e0 VERNIER_VALUE_BYTES=256 ./run.sh plan
VERNIER_WORKLOAD=C ./run.sh plan
VERNIER_WORKLOAD=B VERNIER_COROUTINES=1 ./run.sh plan
```

For scans, `VERNIER_MODE` controls which components run.

| Mode | Base locator | Delta | DPU |
| --- | --- | --- | --- |
| `basic` | Short separator keys | Read the used region | No |
| `li-e0` | Zero-error learned locator | Read the used region | No |
| `loc` | Compact locator | Read the used region | No |
| `direct` | Compact locator | Summaries and two-ended append | No |
| `hot-base` | Compact locator | Summaries and two-ended append | Compressed Base |
| `full` (default) | Compact locator | Summaries and two-ended append | Compressed Base and clustered Delta |

For the cumulative ablation, use `basic`, `loc`, `direct` and `full` on
the same input. Add `hot-base` between `direct` and `full` to separate
the two replica types. The change from `loc` to `direct` includes both
summary maintenance and two-ended append. To isolate the locator, use
`basic`, `li-e0` and `loc`. All three keep the same upper index and Delta layout.

Scans support `VERNIER_VALUE_BYTES=8`, `32`, `128` or `256`.
Point workloads use direct mode. See the [cluster guide](docs/cluster.md)
for trace creation, hardware setup, launch order and result checks.
Run `python3 bench/summarize.py logs/cn[0-7].log` on the eight client
logs for separate LOAD and online counters, throughput and per-operation
p99 latencies. The [metric definitions](docs/cluster.md#5-check-the-result)
explain the byte and request counts.
Use the [baseline guide](baselines/README.md) to replay the same 8-byte
workloads on the four comparison indexes.

[Third-party notices](THIRD_PARTY.md)
