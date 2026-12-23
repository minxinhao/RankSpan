#include "dmindex/replay/backends/chime/trace_stats.h"
namespace chime_index {
void ChimeTraceReplayStats::merge(const ChimeTraceReplayStats &other) {
  latency_samples.insert(latency_samples.end(), other.latency_samples.begin(), other.latency_samples.end());
  total_ops += other.total_ops;
  insert_ops += other.insert_ops;
  read_ops += other.read_ops;
  update_ops += other.update_ops;
  delete_ops += other.delete_ops;
  merge_ops += other.merge_ops;
  scan_ops += other.scan_ops;
  failed_writes += other.failed_writes;
  verified_inserts += other.verified_inserts;
  missing_inserts += other.missing_inserts;
  mismatched_inserts += other.mismatched_inserts;
  verified_updates += other.verified_updates;
  missing_updates += other.missing_updates;
  mismatched_updates += other.mismatched_updates;
  missing_reads += other.missing_reads;
  mismatched_reads += other.mismatched_reads;
  scanned_records += other.scanned_records;
  short_scans += other.short_scans;
  scan_order_violations += other.scan_order_violations;
  scan_lower_bound_violations += other.scan_lower_bound_violations;
  scan_key_decode_failures += other.scan_key_decode_failures;
  scan_value_checks += other.scan_value_checks;
  scan_value_mismatches += other.scan_value_mismatches;
  range_scan_ops += other.range_scan_ops;
  range_scanned_records += other.range_scanned_records;
  range_short_scans += other.range_short_scans;
  range_scan_boundary_skips += other.range_scan_boundary_skips;
  range_order_violations += other.range_order_violations;
  range_lower_bound_violations += other.range_lower_bound_violations;
  range_upper_bound_violations += other.range_upper_bound_violations;
  range_key_decode_failures += other.range_key_decode_failures;
  range_value_checks += other.range_value_checks;
  range_value_mismatches += other.range_value_mismatches;
  rdma_stats.merge(other.rdma_stats);
  if (error.empty() && !other.error.empty()) {
    error = other.error;
  }
}

} // namespace chime_index
