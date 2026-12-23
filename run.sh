#!/usr/bin/env bash
# Run one local role of a Vernier workload. See docs/cluster.md.
set -euo pipefail
umask 077

root=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PREFIX=${PREFIX:-"$root/install"}
role=${1:-plan}
usage() {
    cat <<'HELP'
Usage: ./run.sh [plan|traces|mn|dpu|cn]
Set VERNIER_WORKLOAD to scan1, scan5, scan10 (default), scan50, scan100, e50, A, B, C or D.
VERNIER_MODE selects basic, li-e0, loc, direct, hot-base or full.
Only hot-base and full use the DPU. A-D default to 4 coroutines (1 optional).
For scans VERNIER_VALUE_BYTES accepts 8 (default), 32, 128 or 256.
  plan    Validate the client configuration offline (default)
  traces  Create 100M YCSB load and workload traces in a new TRACE_ROOT
  mn      Start the memory server (160 GiB or 256 GiB)
  dpu     Start the replica service on the attached BlueField
  cn      Start one of eight benchmark clients
See docs/cluster.md for device settings, startup order and checks.
HELP
}
die() { printf '%s\n' "$*" >&2; exit 2; }
[[ $# -le 1 ]] || { usage >&2; exit 2; }
case "$role" in
    help|-h|--help) usage; exit 0 ;;
    plan|traces|mn|dpu|cn) ;;
    *) usage >&2; exit 2 ;;
esac
if compgen -e DMINDEX_ >/dev/null; then
    die "Use a fresh shell without inherited DMINDEX_* settings."
fi

# Protocol flags and workload parameters are shared by all nodes.
source "$root/bench/workloads.sh"
if [[ $role == traces ]]; then
    generate_traces
    exit 0
fi

# Documentation-only addresses are used exclusively by the offline parser.
if [[ $role == plan ]]; then
    : "${RUN_EPOCH:=1}" "${CN_ID:=0}" "${CPU_START:=0}" "${GID_INDEX:=0}"
    : "${MN_ADDR:=192.0.2.1}" "${DPU_ADDR:=192.0.2.2}" "${RDMA_IFACE:=eth0}"
    : "${TRACE_ROOT:=$root/traces}"
fi
[[ ${RUN_EPOCH:-} =~ ^[1-9][0-9]{0,18}$ ]] || die "Set RUN_EPOCH to the same fresh positive integer on all nodes"
export MLX5_TOTAL_UUARS=100

if [[ $role == dpu ]] && ((!use_dpu)); then
    die "Only hot-base and full use a DPU"
fi
if [[ $role == mn ]] && ((!use_dpu)); then
    exec "${ART_HOST:?Set ART_HOST to the vernier_mn executable}" --role server --host "${MN_ADDR:?}" \
        --port "$mn_port" --gid_idx "${GID_INDEX:?}" --mr_id "$mr_id" --mem_gb "$mn_gib" --replicas 0
fi
if [[ $role == mn ]]; then
    export DMINDEX_DPU_EXPORT_ROOT="${EXPORT_ROOT:?Set a private directory on the MN}"
    export DMINDEX_DPU_HOST_PCI="${MN_PCI:?Set the host PCI device}"
    export DMINDEX_S2_EPOCH="$RUN_EPOCH"
    [[ -d $EXPORT_ROOT && ! -e $EXPORT_ROOT/$RUN_EPOCH && ! -L $EXPORT_ROOT/$RUN_EPOCH ]] ||
        die "Create EXPORT_ROOT and choose an unused epoch"
    exec "${ART_HOST:?Set ART_HOST to the vernier_mn executable}" --role server --host "${MN_ADDR:?}" \
        --port "$mn_port" --gid_idx "${GID_INDEX:?}" --mr_id "$mr_id" --mem_gb "$mn_gib"
fi

configure_layout
if [[ $role == dpu ]]; then
    run="${DPU_ROOT:?Set a private directory on the DPU}/$RUN_EPOCH"
    [[ -s $run/export.bin && -s $run/buffer.info && ! -e $run/server.ready && ! -e $run/stop ]] ||
        die "Supply the two fresh MN export files in a new DPU epoch directory"
    start_replica_service
    exit 0
fi

[[ ${CN_ID:-} =~ ^[0-7]$ ]] || die "CN_ID must be 0 through 7"
client="$PREFIX/bin/vernier_bench"
[[ -x $client ]] || die "Missing $client. Install the CMake build first or set PREFIX."
if [[ $role == cn ]]; then
    check_inputs
    run_client --execute-reviewed
else
    echo "Vernier $workload [$mode] (offline) | 8 CNs | 100M keys | $value_bytes B values | 32 KiB Base + 4 KiB Delta"
    echo "16 threads x $streams coroutine(s) | 100 MiB/CN budget | DS enabled=$use_ds"
    run_client
fi
