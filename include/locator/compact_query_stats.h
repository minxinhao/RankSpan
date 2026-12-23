#pragma once
#include <cstdint>
namespace index_bench::tree_extent {
enum class CompactQueryClass : uint8_t {
  Unknown = 0,
  BaseMember = 1,
  DeltaOnly = 2,
  GlobalAbsent = 3
};
struct CompactQueryObservation {
  CompactQueryClass query_class = CompactQueryClass::Unknown;
  bool classified = false, first_read = false, speculative = false, candidate_deviated = false;
  bool rank_observed = true;
  uint64_t b_get_key_checks = 0, b_get_rank_calls = 0, b_get_processing_ns = 0;
  uint32_t first_lo = 0, first_hi = 0, refined_rank = 0, repair_stages = 0, payload_stages = 0;
  uint64_t meta_hits = 0, meta_misses = 0, logical_base_bytes = 0, logical_delta_bytes = 0;
  uint64_t first_base_bytes = 0, repair_bytes = 0, first_payload_wait_ns = 0, repair_wait_ns = 0;
  bool repair_left = false, repair_right = false;
  // Optional Scan1 route diagnostics, only populated for selected request samples.
  uint8_t initial_route_class = 0; // 1 cached leaf, 2 cached internal, 3 root/miss
  uint32_t initial_route_attempts = 0;
  uint64_t initial_route_ns = 0, diagnostic_upper_reads = 0, diagnostic_upper_bytes = 0;
  uint64_t diagnostic_context_ns = 0, diagnostic_context_read_wait_ns = 0;
};
inline const char *compact_class_name(CompactQueryClass c) {
  switch (c) {
  case CompactQueryClass::BaseMember:
    return "Base-member";
  case CompactQueryClass::DeltaOnly:
    return "Delta-only";
  case CompactQueryClass::GlobalAbsent:
    return "Global-absent";
  default:
    return "Unknown";
  }
}
} // namespace index_bench::tree_extent
