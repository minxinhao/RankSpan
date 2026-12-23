#!/usr/bin/env bash
# Replay the inputs from ./run.sh traces with one baseline, one local role at a time.
set -euo pipefail
umask 077

die() { printf '%s\n' "$*" >&2; exit 2; }
usage() {
    echo 'Usage: ./baselines/compare.sh {dart|deft|chime|smart} {mn|cn}'
    echo 'Both roles need MN_ADDR, RDMA_IFACE and GID_INDEX. Set TRACE_ROOT, RUN_EPOCH, CN_ID and CPU_START on each CN.'
}
case ${1:-} in -h|--help|help) usage; exit 0 ;; esac
[[ $# == 2 && ( $2 == mn || $2 == cn ) ]] || { usage >&2; exit 2; }
index=$1
case $index in
    dart)  driver=test_dart ;;
    deft)  driver=test_deft_trace ;;
    chime) driver=test_chime_rdma_replay_trace ;;
    smart) driver=test_smart_rdma_replay_trace ;;
    *) usage >&2; exit 2 ;;
esac
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$root/bench/workloads.sh"
[[ $value_bytes == 8 ]] || die "The four baseline profiles use 8 B values"
bin="${PREFIX:-$root/install}/bin/$driver"
[[ -x $bin ]] || die "Missing $bin. Install the baseline targets first or set PREFIX."
if compgen -e DMINDEX_ >/dev/null; then
    die "Use a fresh shell without inherited DMINDEX_* settings."
fi
: "${MN_ADDR:?Set the memory node IPv4 address}" "${RDMA_IFACE:?Set the local RDMA network interface}"
[[ ${GID_INDEX:-} =~ ^[0-9]+$ ]] || die "Set GID_INDEX for port 1"

# Resolve the interface to one active verbs device on this host.
devices=()
for entry in /sys/class/infiniband/*/ports/1/gid_attrs/ndevs/"$GID_INDEX"; do
    [[ -r $entry && $(<"$entry") == "$RDMA_IFACE" ]] || continue
    port=${entry%/gid_attrs/*}
    [[ $(<"$port/state") == *ACTIVE ]] || continue
    device=${port%/ports/1}
    devices+=("${device##*/}")
done
[[ ${#devices[@]} == 1 ]] || die "Expected one active device on $RDMA_IFACE, port 1, GID $GID_INDEX"
export DMINDEX_REPLAY_RDMA_DEVICE="${devices[0]}"

if [[ $2 == mn ]]; then
    case $index in
        smart|chime)
            exec "$bin" --mem-node --serve-forever --server-port "$mn_port" \
                --mem-size-gb 160 --gid-idx "$GID_INDEX" --mr-id "$mr_id" ;;
        dart|deft)
            exec "$bin" --role server --host "$MN_ADDR" --port "$mn_port" \
                --gid_idx "$GID_INDEX" --mr_id "$mr_id" --mem_gb 160 --server_seconds 0 ;;
    esac
fi

[[ ${CN_ID:-} =~ ^[0-7]$ ]] || die "CN_ID must be 0 through 7"
[[ ${CPU_START:-} =~ ^[0-9]+$ ]] || die "Set CPU_START to the first worker core"
[[ ${RUN_EPOCH:-} =~ ^[1-9][0-9]{0,18}$ ]] || die "Use one fresh positive RUN_EPOCH across all CNs"
load="${TRACE_ROOT:?Set TRACE_ROOT to the directory created by ./run.sh traces}/load"
scan="$TRACE_ROOT/$trace_dir"
check_inputs
export DMINDEX_OFFICIAL_E_COUNTS="$records,$requests,$inserts" DMINDEX_OFFICIAL_E_TRACE_KEYS=1
if ((point)); then export DMINDEX_OFFICIAL_POINT_REPLAY=1; fi
export DMINDEX_OFFICIAL_E_VALUE_BYTES=8 DMINDEX_REPLAY_VALUE_MODE=dataintegrity-zero
export MLX5_TOTAL_UUARS=100 DMINDEX_PERF_ENABLED=1 DMINDEX_PERF_SAMPLE_LOG2=10 DMINDEX_OP_LATENCY_SAMPLE_LOG2=12

# The two driver families use different native argument names.
case $index in
    smart|chime)
        args=(--servers "$MN_ADDR" --server-ports "$mn_port" --gid-idx "$GID_INDEX" --mr-id "$mr_id"
              --load-trace-root "$load" --run-trace-root "$scan" --preload-trace --verify-inserts --check-scans
              --load-max-ops 0 --run-max-ops 0 --threads 16 --coros "$streams" --num-comp 8 --machine-id "$CN_ID" --run-epoch "$RUN_EPOCH"
              --cpu-start "$CPU_START" --cpu-stride 1 --coord-timeout-seconds 300
              --buf-mb 1 --max-coro 256 --cq-size 64 --key-mode official_ycsb_string --key-size 0 --value-size 8) ;;
    dart|deft)
        args=(--role client --host "$MN_ADDR" --port "$mn_port" --gid_idx "$GID_INDEX" --ib_port 1 --mr_id "$mr_id"
              --load_trace_root "$load" --run_trace_root "$scan" --preload_trace --verify_load_search
              --load_max_ops 0 --run_max_ops 0 --server_seconds 0
              --threads 16 --coro "$streams" --num_comp 8 --machine_id "$CN_ID" --cpu_start "$CPU_START" --cpu_stride 1
              --coord_timeout_seconds 300 --mem_gb 160 --tempmp_size 67108864 --buf_per_coro_mb 1
              --max_coro 256 --cq_size 64 --key_mode official_ycsb_string --key_size 0 --value_size 8) ;;
esac
case $index in
    smart)
        exec "$bin" "${args[@]}" --local-lock-table --local-lock-num 65536 \
            --fixed-entry-cache --fixed-entry-cache-mb 100 --fixed-entry-cache-hybrid --no-range-cache-survivors \
            --scan-cache-start point --scan-leaf-batch 60 --scan-node-batch 1 --max-retry 1000000 --barrier-yield-us 0 ;;
    chime)
        exec "$bin" "${args[@]}" --local-key-lock-slots 65536 --leaf-hash-filter \
            --cache-budget-mb 100 --idx-cache-percent 30 --common-slot-snapshot-cache-mb 30 \
            --progress-interval 0 --slow-op-ms 0 --inflight-op-ms 0 \
            --load-no-idx-cache-maintenance --max-lock-retry 1000000 --lock-retry-yield-us 0 \
            --lock-cas verbs --phase-barrier per-coro-smart ;;
    dart)
        exec "$bin" "${args[@]}" --memory_hosts "$MN_ADDR" --memory_ports "$mn_port" --num_mem_machine 1 \
            --run_epoch "$RUN_EPOCH" --check_scans --smoke_keys 10 --local_key_lock_slots 65536 --hash_bucket_size 128 \
            --initial_node_slots 8 --grow_protocol entry_freeze --slot_mutation_protocol cas \
            --skip_table_lookup 1 --skip_table_maintenance 1 --skip_table_doorbell 0 --express_meta_cache_bytes 0 \
            --index_cache_bytes 104857600 --index_cache_exact_only 0 --index_cache_prefix_only 0 --index_cache_radix 0 ;;
    deft)
        exec "$bin" "${args[@]}" --hosts "$MN_ADDR" --ports "$mn_port" --init_epoch "$RUN_EPOCH" \
            --verify_run_scans --skip_ops 0 --max_ops 0 --replay_progress_interval 0 \
            --kv_layout record --enable_local_lock_table --local_lock_num 65536 \
            --leaf_hash_filter --no_serialize_smo --leaf_fast_write_shared_lock --parent_edge_proof_entries 65536 \
            --enable_cache --cache_size_mb 100 --cache_stats --common_slot_snapshot_cache_mb 30 ;;
esac
