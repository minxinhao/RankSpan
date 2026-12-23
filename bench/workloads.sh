# Common workload, trace layout and RDMA settings for Vernier and the baselines.
records=100000000
workload=$(printf '%s' "${VERNIER_WORKLOAD:-scan10}" | tr 'A-Z' 'a-z')
trace_dir=$workload
point=0
inserts=0
requests=$records
case "$workload" in
    scan1|scan5|scan10|scan50|scan100)
        scan_length=${workload#scan}
        requests=95004371
        ;;
    e50)
        scan_length=50
        inserts=4995629
        ;;
    a|b|c|d)
        point=1
        scan_length=100
        [[ $workload != d ]] || inserts=5001168
        ;;
    *) die "VERNIER_WORKLOAD must be scan1, scan5, scan10, scan50, scan100, e50, A, B, C or D" ;;
esac
streams=${VERNIER_COROUTINES:-4}
if ((point)); then
    mode=${VERNIER_MODE:-direct}
    [[ $mode == direct ]] || die "Point workloads run in direct mode"
    [[ $streams == 1 || $streams == 4 ]] || die "Select 1 or 4 coroutines for point operations"
else
    [[ $streams == 4 ]] || die "The published scan traces use four coroutines"
    mode=${VERNIER_MODE:-full}
fi
# A mode is the only input that selects a locator, summary format and replica policy.
use_ds=0
use_dpu=0
locator=b
case "$mode" in
    basic)    locator=shortsep ;;
    li-e0)    locator=li-e0 ;;
    loc)      ;;
    direct)   use_ds=1 ;;
    hot-base|full) use_ds=1; use_dpu=1 ;;
    *) die "Select basic, li-e0, loc, direct, hot-base or full" ;;
esac
# The trace carries the same 8 B values in each replay. The client expands
# them to the selected size before inserts and validates the complete value.
value_bytes=${VERNIER_VALUE_BYTES:-8}
case "$value_bytes" in
    8) ;;
    32|128|256) (( !point )) || die "Point workloads use 8 B values" ;;
    *) die "Supported value sizes are 8, 32, 128 and 256 bytes" ;;
esac
arena_mib=$((1276 / streams))
mn_gib=160
if [[ $value_bytes == 256 ]]; then
    mn_gib=256
    arena_mib=511
fi
# The client expects the legacy slot width when summaries are disabled.
ds_bytes=$((use_ds ? 2 : 4))
mn_port=${MN_PORT:-29553}
dpu_port=${DPU_PORT:-29578}
mr_id=${MR_ID:-253}

generate_traces() {
    local tool="$PREFIX/bin/ycsb_trace_tool"
    [[ -x $tool ]] || die "Missing $tool"
    # The generator replaces its destination. Only use new child directories.
    mkdir -- "${TRACE_ROOT:?Set TRACE_ROOT to a new directory}"
    local common=(--official_ycsb --recordcount "$records" --insertcount "$records"
            --num_cn 8 --threads_per_cn 16 --coro_per_thread "$streams" --seed 2333
            --load_stream_policy round_robin --keyspace_policy global
            --load_pattern sequential --requestdistribution zipfian
            --zipfian_theta .99 --max_scan_len 100 --value_len 8)
    "$tool" gen --output "$TRACE_ROOT/load" --workload load --operationcount "$records" "${common[@]}"
    grep -qx "insert_ops=$records" "$TRACE_ROOT/load/stats_load.txt" || die "Unexpected insert count"
    if ((point)); then
        local distribution=zipfian
        if [[ $trace_dir == d ]]; then distribution=latest; fi
        "$tool" gen --output "$TRACE_ROOT/$trace_dir" --workload "$trace_dir" --prebound_point \
            --recordcount "$records" --operationcount "$requests" --value_len 8 \
            --requestdistribution "$distribution" --seed 2333 --num_cn 8 --threads_per_cn 16 --coro_per_thread "$streams"
        return
    fi
    local opts=(--length "$scan_length")
    [[ $workload != e50 ]] || opts+=(--keep_inserts)
    "$tool" project --output "$TRACE_ROOT/$trace_dir" --workload e --operationcount "$records" \
        "${common[@]}" "${opts[@]}"
    local stats="$TRACE_ROOT/$trace_dir/stats_run.txt"
    grep -qx "scan_ops=$((requests-inserts))" "$stats" || die "Unexpected scan count"
    grep -qx "insert_ops=$inserts" "$stats" || die "Unexpected insert count"
    grep -qx "scan_len_min=$scan_length" "$stats" && grep -qx "scan_len_max=$scan_length" "$stats" ||
        die "Unexpected scan length"
}

check_inputs() {
    local base="${TRACE_ROOT:?Set TRACE_ROOT to the directory created by ./run.sh traces}"
    local dir id
    for dir in "$base/load" "$base/$trace_dir"; do
        grep -Fxq "num_cn=8" "$dir/manifest.txt" &&
            grep -Fxq "threads_per_cn=16" "$dir/manifest.txt" &&
            grep -Fxq "coro_per_thread=$streams" "$dir/manifest.txt" &&
            grep -Fxq "recordcount=$records" "$dir/manifest.txt" ||
            die "Trace layout mismatch in $dir"
        for ((id=0;id<16*streams;id++));do
            [[ -s $dir/cn_$CN_ID/stream_$id.bin ]] || die "Missing stream $id in $dir for CN $CN_ID"
        done
    done
}

configure_layout() {
    # All locator-only modes use the same single-ended Delta.
    ((use_ds)) || return 0
    if ((value_bytes > 8)); then export DMINDEX_ART_RA_BIDELTA_WIDE_SLOTS=1; fi
    export DMINDEX_ART_RA_BI_DELTA=1 DMINDEX_ART_RA_BIDELTA_SPEC_SIDE=1
    export DMINDEX_ART_RA_DS_FINGERPRINT=new-key-bit
    export DMINDEX_ART_RA_DS_PREFIX_CACHE=1 DMINDEX_ART_RA_D2_TOTAL_MIB=100
    if ((point)); then
        export DMINDEX_OFFICIAL_POINT_REPLAY=1
        return
    fi
    ((use_dpu)) || return 0
    export DMINDEX_ART_RA_DPU_BASE_VIEW=1
    [[ $mode == full ]] || return 0
    export DMINDEX_ART_RA_DPU_SIDE_TAGS=1 DMINDEX_ART_RA_DPU_ORDERED_DELTA=1
    export DMINDEX_ART_RA_DPU_ORDERED_DELTA_DS=live DMINDEX_ART_RA_DPU_ORDERED_DELTA_ARM_DDR=1
    export DMINDEX_ART_RA_DPU_ORDERED_DELTA_DIRECT_REFRESH=1 DMINDEX_ART_RA_DPU_ORDERED_DELTA_SUCCESSORS=1
    export DMINDEX_ART_RA_DPU_ORDERED_DELTA_ROLLING=1 DMINDEX_ART_RA_DPU_ORDERED_DELTA_REFRESH_MS=250
    export DMINDEX_ART_RA_DPU_DELTA_DS_ONLY_RESERVE_BYTES=4194304
    export DMINDEX_ART_RA_DPU_DELTA_PRUNE_PREFILL=1 DMINDEX_ART_RA_DPU_DELTA_MIN_SAVING=1
}

start_replica_service() {
    local backend=native-dpa-base-delta cache_mib=256
    if [[ $mode == hot-base ]]; then
        # The client still appends at both ends. Only the full DPU service decodes tags.
        export DMINDEX_ART_RA_BIDELTA_SPEC_SIDE=0
        backend=native-dpa-precompressed
        cache_mib=8
    fi
    export DMINDEX_DPA_BIND_ADDR="${DPU_ADDR:?Set the DPU IPv4 address}"
    export DMINDEX_DPA_DELTA_GATHER=1 DMINDEX_DPA_PATH_MTU=1024 DMINDEX_DPA_BASE_LZ4=1
    export DMINDEX_DPA_BASE_FRAME_CRC=1 DMINDEX_DPA_BASE_PARALLEL_BUILD=1 DMINDEX_DPA_BASE_FRAME_RECORDS=16
    exec taskset -c "${DPU_CPUS:-3-10}" "${DPA_SERVICE:?Set the path to dpa_delta_service}" \
        "${DPU_PCI:?Set the DPU PCI device}" "$run" "$dpu_port" 128 "$backend" "$cache_mib" 1 402653184 read
}

run_client() {
    # Replica reads and source selection (Section 4.4).
    export DMINDEX_ART_RA_RDMA_IFACE="${RDMA_IFACE:?Set the CN network interface}"
    if ((!point && !inserts)) && [[ $role == cn ]]; then
        # Removing inserts leaves each source with its own number of scans.
        IFS= read -r DMINDEX_ART_RA_PREBOUND_E_SOURCE_COUNTS < "$TRACE_ROOT/$trace_dir/source-counts.txt"
        export DMINDEX_ART_RA_PREBOUND_E_SOURCE_COUNTS
    fi
    if ((use_dpu)); then
        export DMINDEX_ART_RA_DPU_HOST="${DPU_ADDR:?}" DMINDEX_ART_RA_DPU_PORT="$dpu_port"
        export DMINDEX_ART_RA_DPU_GROUP_SIZE=4 DMINDEX_ART_RA_DPU_PATH_MTU=1024 DMINDEX_ART_RA_DPU_E_TWO_CORO=1
        export DMINDEX_ART_RA_DPU_IMM=1 DMINDEX_ART_RA_DPU_FULL_SCAN=precompressed DMINDEX_ART_RA_DPU_SCAN_READ=1
        export DMINDEX_ART_RA_DPU_BASE_FRAME_CRC=1
        export DMINDEX_ART_RA_DPU_LZ4_BASE=1
        export DMINDEX_ART_RA_DPU_BASE_FULL_HEAT=1 DMINDEX_ART_RA_DPU_BASE_HEAT_OPS=4096
    fi
    if [[ $mode == full ]]; then
        export DMINDEX_ART_RA_DPU_BASE_WITH_DELTA=1 DMINDEX_ART_RA_DPU_PREFILL=1 DMINDEX_ART_RA_DPU_SCAN_CREDIT=1
        export DMINDEX_ART_RA_DPU_INFLIGHT_PER_RC=1 DMINDEX_ART_RA_DPU_MIN_SCAN_LENGTH=1
        export DMINDEX_ART_RA_DPU_DELTA_BATCH_PREFILL=1 DMINDEX_ART_RA_DPU_DELTA_PREFILL_LIMIT_MIB=256
        export DMINDEX_ART_RA_DPU_ORDERED_TAIL_MIN_SAVING=512
    fi

    # Base locator (Section 4.2).
    export DMINDEX_COMPACT_CODEC="$locator"
    if [[ $locator == b ]]; then
        export DMINDEX_B_GET_MODE=witness DMINDEX_TRIE_HEADER=compact-v1
        export DMINDEX_COMPACT_BUILD_FAST=flat DMINDEX_ART_RA_D1_SUBTREE_BITS=1 DMINDEX_ART_RA_B_LOCAL_SPLIT=1
    fi
    export DMINDEX_ART_RA_META_RECLAIM=1 DMINDEX_ART_RA_REUSE_BUILT_META=1

    # Delta summaries and placement (Section 4.3).
    if ((use_ds)); then
        export DMINDEX_ART_RA_DS_COORDINATE=base-relative DMINDEX_ART_RA_DS_PLAN=base-bound-1
        export DMINDEX_ART_RA_DS_READ_PREFIX_BYTES=192 DMINDEX_ART_RA_DPU_DELTA_MISS_SPAN_SAVING=512
        export DMINDEX_ART_RA_BATCH_BLIND_WITNESS=1 DMINDEX_ART_RA_DELTA_CAPACITY=4096
        export DMINDEX_ART_RA_BIDELTA_READ_FIRST_WAIT=1 DMINDEX_ART_RA_BIDELTA_READ_BEFORE_FAA_POST=1
    fi

    # Routing, cache budgets, replay and instrumentation.
    export DMINDEX_RANGE_ENTRY=0 DMINDEX_SIBLING_RANGE=0 DMINDEX_BASE_META_DIRECT=0
    export DMINDEX_CONFIGURED_RUN=1 DMINDEX_SCAN_CURSOR=1 DMINDEX_DEFER_INTERNAL=1
    export DMINDEX_BASEONLY_CPU_COUNTERS=1
    export DMINDEX_RUN_META_MODE=limited DMINDEX_ROUTE_ACCOUNTED_BUDGET=1
    export DMINDEX_CACHE_CAPACITY_DIAG=1 DMINDEX_META_ESTIMATED_OBJECT_BYTES=480
    export DMINDEX_ARRAY_RETAIN_LIMIT_MIB=16384 DMINDEX_RANGE_UPPER_MIN_CAPACITY=4
    export DMINDEX_PERF_ENABLED=1 DMINDEX_PERF_SAMPLE_LOG2=10 DMINDEX_OP_LATENCY_SAMPLE_LOG2=12
    export DMINDEX_CPU_FREQ_SAMPLE_OPS=8192 DMINDEX_DETAILED_METRICS=0
    export DMINDEX_REPLAY_VALUE_MODE=dataintegrity-zero DMINDEX_OFFICIAL_E_TRACE_KEYS=1
    export DMINDEX_GET_INPUT_OPS="$requests"

    exec "$client" "$@" \
        --compact-split-only 1 --post-load-full-verifier 1 --query-exact-verifier 1 --upper-page-bytes 4096 \
        --extent-bytes 32768 --base-capacity-bytes 32768 --delta-bytes 4096 --art-ra 1 --art-ra-ds "$use_ds" \
        --art-ra-ds-entry-bytes "$ds_bytes" --art-ra-pos residual --art-ra-meta-ways 8 --art-ra-direct-put-faa 1 \
        --art-ra-maintenance-perf 1 --art-ra-omit-zero-delta 1 --query-phases e --scan-lengths "$scan_length" \
        --get-queries "$requests" --scan-queries 50000000 --meta-cache-modes '' --route-cache prefix-slot-array \
        --seed 2333 --key-bytes 27 --trace-mode common --cpu-start "${CPU_START:?}" --threads 16 --coroutines "$streams" \
        --port "$mn_port" --gid-index "${GID_INDEX:?}" --mr-id "$mr_id" --scan-modes count-planned \
        --prefix-audit-record-bytes 0 --group-records 1 --cache-mib 80 --upper-cache-mib 16 \
        --directory-cache-mib 64 --dir-cache 1 --prefix-direct-open 1 --prefix-direct-prewarm 0 \
        --bounded-base-meta 1 --meta-full-mib 2048 --upper-kind art --art-prefix-cache 1 --prefix-owned-leaves 1 \
        --art8-mode 1 --art8-mixed-ops 0 --cache-state cold --compact-allow-rebuild 1 --structure-audit 0 \
        --value-bytes "$value_bytes" --hosts "${MN_ADDR:?}" --num-cn 8 --cn-id "$CN_ID" --run-epoch "$RUN_EPOCH" \
        --enable-multicn 1 --arena-mib-per-source-per-mn "$arena_mib" --records "$records" \
        --get-trace-root "${TRACE_ROOT:?}/$trace_dir" --load-trace-root "$TRACE_ROOT/load" --scan-trace-root "$TRACE_ROOT/$trace_dir"
}
