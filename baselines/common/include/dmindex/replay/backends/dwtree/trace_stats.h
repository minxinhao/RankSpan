#pragma once
#include "dmindex/replay/backends/dwtree/generator.h"
#include <cstdint>
#include "dmindex/replay/operation_latency.h"
namespace index_test {
struct TraceReplayStats {
  uint64_t insert_ops = 0;
  uint64_t read_ops = 0;
  uint64_t update_ops = 0;
  uint64_t delete_ops = 0;
  uint64_t merge_ops = 0;
  uint64_t scan_ops = 0;
  uint64_t request_bytes = 0;
  uint64_t response_bytes = 0;
  uint64_t missing_reads = 0;
  uint64_t mismatched_reads = 0;
  uint64_t scanned_records = 0;
  uint64_t short_scans = 0;
  uint64_t scan_order_violations = 0;
  uint64_t scan_lower_bound_violations = 0;
  uint64_t scan_key_decode_failures = 0;
  uint64_t scan_value_checks = 0;
  uint64_t scan_value_mismatches = 0;
  uint64_t loop_ops = 0;
  uint64_t loop_ns = 0;
  double loop_iops = 0.0;
  std::vector<dmindex::replay::OperationLatencySample> latency_samples;

  uint64_t total_ops() const {
    return insert_ops + read_ops + update_ops + delete_ops + merge_ops +
           scan_ops;
  }

  uint64_t total_bytes() const { return request_bytes + response_bytes; }
};

inline void account_trace_op(TraceReplayStats& stats,
                             ycsb_trace::OpType op_type) {
  switch (op_type) {
    case ycsb_trace::OpType::Insert:
      ++stats.insert_ops;
      break;
    case ycsb_trace::OpType::Read:
      ++stats.read_ops;
      break;
    case ycsb_trace::OpType::Update:
      ++stats.update_ops;
      break;
    case ycsb_trace::OpType::Delete:
      ++stats.delete_ops;
      break;
    case ycsb_trace::OpType::Merge:
      ++stats.merge_ops;
      break;
    case ycsb_trace::OpType::Scan:
      ++stats.scan_ops;
      break;
  }
}

struct TraceVerifyStats {
  uint64_t checked_keys = 0;
  uint64_t missing_keys = 0;
  uint64_t value_mismatches = 0;
  uint64_t request_bytes = 0;
  uint64_t response_bytes = 0;

  bool ok() const { return missing_keys == 0 && value_mismatches == 0; }
};

} // namespace index_test
