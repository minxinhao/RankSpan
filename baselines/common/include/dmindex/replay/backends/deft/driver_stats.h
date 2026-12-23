#pragma once
#include "dmindex/replay/backends/dwtree/trace_stats.h"
#include <algorithm>
#include <vector>
namespace dmindex::replay::deft_driver {
using index_test::TraceReplayStats;
using index_test::TraceVerifyStats;
struct WorkerResult {
  uint32_t thread_id = 0;
  TraceReplayStats stats;
  double elapsed_s = 0.0;
  double loop_iops_sum = 0.0;
  double max_coro_loop_s = 0.0;
};

struct ReplayPhaseStats {
  TraceReplayStats total;
  std::vector<WorkerResult> threads;
  std::vector<uint64_t> stream_completion_ops;
  double elapsed_s = 0.0;
  double loop_iops_sum = 0.0;
  double max_thread_loop_s = 0.0;
  double cpu_s = 0.0;
};

struct VerifyWorkerResult {
  uint32_t thread_id = 0;
  TraceVerifyStats stats;
  double elapsed_s = 0.0;
};

struct VerifyPhaseStats {
  TraceVerifyStats total;
  std::vector<VerifyWorkerResult> threads;
  double elapsed_s = 0.0;
};

inline void add_stats(TraceReplayStats& dst, const TraceReplayStats& src) {
  dst.latency_samples.insert(dst.latency_samples.end(), src.latency_samples.begin(), src.latency_samples.end());
  dst.insert_ops += src.insert_ops;
  dst.read_ops += src.read_ops;
  dst.update_ops += src.update_ops;
  dst.delete_ops += src.delete_ops;
  dst.merge_ops += src.merge_ops;
  dst.scan_ops += src.scan_ops;
  dst.request_bytes += src.request_bytes;
  dst.response_bytes += src.response_bytes;
  dst.missing_reads += src.missing_reads;
  dst.mismatched_reads += src.mismatched_reads;
  dst.scanned_records += src.scanned_records;
  dst.short_scans += src.short_scans;
  dst.scan_order_violations += src.scan_order_violations;
  dst.scan_lower_bound_violations += src.scan_lower_bound_violations;
  dst.scan_key_decode_failures += src.scan_key_decode_failures;
  dst.scan_value_checks += src.scan_value_checks;
  dst.scan_value_mismatches += src.scan_value_mismatches;
  dst.loop_ops += src.loop_ops;
  dst.loop_ns = std::max(dst.loop_ns, src.loop_ns);
}

inline void add_verify_stats(TraceVerifyStats& dst, const TraceVerifyStats& src) {
  dst.checked_keys += src.checked_keys;
  dst.missing_keys += src.missing_keys;
  dst.value_mismatches += src.value_mismatches;
  dst.request_bytes += src.request_bytes;
  dst.response_bytes += src.response_bytes;
}
}  // namespace dmindex::replay::deft_driver
