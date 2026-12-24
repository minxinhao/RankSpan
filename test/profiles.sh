#!/usr/bin/env bash
# Exercise the actual client parser without allocating an MR or reading traces.
set -euo pipefail
cd "$(dirname "$0")/.."
client=$1
role=plan
die() { echo "$*" >&2; exit 2; }
export MLX5_TOTAL_UUARS=100
MN_ADDR=192.0.2.1 DPU_ADDR=192.0.2.2 RDMA_IFACE=eth0
CN_ID=0 CPU_START=0 RUN_EPOCH=1 GID_INDEX=0 TRACE_ROOT=/dev/null

check() (
    VERNIER_WORKLOAD=$1 VERNIER_MODE=$2 VERNIER_VALUE_BYTES=$3 VERNIER_COROUTINES=$4
    source bench/workloads.sh
    configure_layout
    [[ $locator == "$5" && $streams == "$6" && $scan_length == "$7" ]]
    [[ ${DMINDEX_ART_RA_DS_PREFIX_CACHE:-0} == "$8" && $use_ds == "$8" ]]
    [[ ${DMINDEX_ART_RA_DPU_BASE_VIEW:-0} == "$9" && $use_dpu == "$9" ]]
    [[ ${DMINDEX_ART_RA_DPU_ORDERED_DELTA:-0} == "${10}" ]]
    run_client
)

# Workload, mode, value size, coroutines, locator, effective coroutines,
# request length, cached summaries, Base replica, Delta replica.
check scan5   ''       8   '' b        4 5   1 1 1
check scan100 hot-base 8   '' b        4 100 1 1 0
check scan1   li-e0    256 '' li-e0    4 1   0 0 0
check scan1   loc      256 '' b        4 1   0 0 0
check scan50  basic    8   '' shortsep 4 50  0 0 0
check e50     direct   8   '' b        4 50  1 0 0
check A       ''       8   '' b        4 100 1 0 0
check C       ''       8   1  b        1 100 1 0 0

# Inspect the server arguments without starting a server or exporting memory.
check_server() (
    export ART_HOST=/bin/echo MN_ADDR GID_INDEX RUN_EPOCH
    export VERNIER_MODE=$1 VERNIER_VALUE_BYTES=$2 VERNIER_WORKLOAD=scan1
    export EXPORT_ROOT="$PWD" MN_PCI=unused
    actual=$(./run.sh mn)
    [[ $actual == *"--mem_gb $3 --replicas $4" ]]
)
check_server loc      256 256 0
check_server direct   8   160 0
check_server hot-base 8   160 1
check_server full     256 256 1
