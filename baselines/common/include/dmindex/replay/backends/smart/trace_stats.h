#pragma once
#include <cstdint>
#include <string>
#include "dmindex/replay/operation_latency.h"
namespace smart_index {
struct SmartTraceReplayStats {
  uint64_t total_ops = 0;
  uint64_t insert_ops = 0;
  uint64_t read_ops = 0;
  uint64_t update_ops = 0;
  uint64_t delete_ops = 0;
  uint64_t merge_ops = 0;
  uint64_t scan_ops = 0;
  uint64_t verified_inserts = 0;
  uint64_t missing_inserts = 0;
  uint64_t mismatched_inserts = 0;
  uint64_t verified_updates = 0;
  uint64_t missing_updates = 0;
  uint64_t mismatched_updates = 0;
  uint64_t skipped_read_checks = 0;
  uint64_t skipped_read_ops = 0;
  uint64_t missing_reads = 0;
  uint64_t mismatched_reads = 0;
  uint64_t scanned_records = 0;
  uint64_t short_scans = 0;
  uint64_t scan_order_violations = 0;
  uint64_t scan_lower_bound_violations = 0;
  uint64_t scan_key_decode_failures = 0;
  uint64_t scan_value_checks = 0;
  uint64_t scan_value_mismatches = 0;
  std::string error;
  std::string first_error_detail;
  std::vector<dmindex::replay::OperationLatencySample> latency_samples;

  void merge(const SmartTraceReplayStats &other);
  bool ok() const {
    return error.empty() && missing_inserts == 0 &&
           mismatched_inserts == 0 && missing_updates == 0 &&
           mismatched_updates == 0 && missing_reads == 0 &&
           mismatched_reads == 0 && scan_order_violations == 0 &&
           scan_lower_bound_violations == 0 &&
           scan_key_decode_failures == 0 && scan_value_mismatches == 0;
  }
};

} // namespace smart_index
