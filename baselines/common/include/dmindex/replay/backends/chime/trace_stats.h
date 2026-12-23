#pragma once
#include "chime/chime_rdma_client.h"
#include <cstdint>
#include <string>
#include "dmindex/replay/operation_latency.h"
namespace chime_index {
struct ChimeTraceReplayStats {
  uint64_t total_ops = 0;
  uint64_t insert_ops = 0;
  uint64_t read_ops = 0;
  uint64_t update_ops = 0;
  uint64_t delete_ops = 0;
  uint64_t merge_ops = 0;
  uint64_t scan_ops = 0;
  uint64_t failed_writes = 0;
  uint64_t verified_inserts = 0;
  uint64_t missing_inserts = 0;
  uint64_t mismatched_inserts = 0;
  uint64_t verified_updates = 0;
  uint64_t missing_updates = 0;
  uint64_t mismatched_updates = 0;
  uint64_t missing_reads = 0;
  uint64_t mismatched_reads = 0;
  uint64_t scanned_records = 0;
  uint64_t short_scans = 0;
  uint64_t scan_order_violations = 0;
  uint64_t scan_lower_bound_violations = 0;
  uint64_t scan_key_decode_failures = 0;
  uint64_t scan_value_checks = 0;
  uint64_t scan_value_mismatches = 0;
  uint64_t range_scan_ops = 0;
  uint64_t range_scanned_records = 0;
  uint64_t range_short_scans = 0;
  uint64_t range_scan_boundary_skips = 0;
  uint64_t range_order_violations = 0;
  uint64_t range_lower_bound_violations = 0;
  uint64_t range_upper_bound_violations = 0;
  uint64_t range_key_decode_failures = 0;
  uint64_t range_value_checks = 0;
  uint64_t range_value_mismatches = 0;
  ChimeRdmaRuntimeStats rdma_stats;
  std::string error;
  std::vector<dmindex::replay::OperationLatencySample> latency_samples;

  void merge(const ChimeTraceReplayStats &other);
  bool ok() const {
    return error.empty() && failed_writes == 0 && missing_inserts == 0 &&
           mismatched_inserts == 0 && missing_updates == 0 &&
           mismatched_updates == 0 && missing_reads == 0 &&
           mismatched_reads == 0 && scan_order_violations == 0 &&
           scan_lower_bound_violations == 0 &&
           scan_key_decode_failures == 0 && scan_value_mismatches == 0 &&
           range_order_violations == 0 &&
           range_lower_bound_violations == 0 &&
           range_upper_bound_violations == 0 &&
           range_key_decode_failures == 0 &&
           range_value_mismatches == 0;
  }
};

} // namespace chime_index
