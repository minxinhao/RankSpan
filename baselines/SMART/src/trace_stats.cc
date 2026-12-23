#include "dmindex/replay/backends/smart/trace_stats.h"
namespace smart_index {
void SmartTraceReplayStats::merge(const SmartTraceReplayStats &other) {
  latency_samples.insert(latency_samples.end(), other.latency_samples.begin(), other.latency_samples.end());
  total_ops += other.total_ops;
  insert_ops += other.insert_ops;
  read_ops += other.read_ops;
  update_ops += other.update_ops;
  delete_ops += other.delete_ops;
  merge_ops += other.merge_ops;
  scan_ops += other.scan_ops;
  verified_inserts += other.verified_inserts;
  missing_inserts += other.missing_inserts;
  mismatched_inserts += other.mismatched_inserts;
  verified_updates += other.verified_updates;
  missing_updates += other.missing_updates;
  mismatched_updates += other.mismatched_updates;
  skipped_read_checks += other.skipped_read_checks;
  skipped_read_ops += other.skipped_read_ops;
  missing_reads += other.missing_reads;
  mismatched_reads += other.mismatched_reads;
  scanned_records += other.scanned_records;
  short_scans += other.short_scans;
  scan_order_violations += other.scan_order_violations;
  scan_lower_bound_violations += other.scan_lower_bound_violations;
  scan_key_decode_failures += other.scan_key_decode_failures;
  scan_value_checks += other.scan_value_checks;
  scan_value_mismatches += other.scan_value_mismatches;
  if (error.empty() && !other.error.empty()) {
    error = other.error;
  }
  if (first_error_detail.empty() && !other.first_error_detail.empty()) {
    first_error_detail = other.first_error_detail;
  }
}

} // namespace smart_index
