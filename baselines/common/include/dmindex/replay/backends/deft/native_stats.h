#pragma once
#include "deft/deft_index.h"
#include "dmindex/runtime/adapters/deft/driver_coordination.h"
#include <algorithm>
#include <array>
#include <vector>
namespace dmindex::replay::deft_driver {
using index_bench::deft::DeftIndexCacheStats;
using index_bench::deft::DeftIndexCache;
using index_bench::deft::DeftByteIndexCache;
using index_bench::deft::DeftTreeStats;
using index_bench::deft::DeftRecordStoreStats;
using index_bench::deft::DeftRdmaStats;
using index_bench::deft::DeftLocalLockStats;
using dmindex::runtime::deft_driver::DeftReplayStream;
inline void add_cache_stats(DeftIndexCacheStats& out,
                     const DeftIndexCacheStats& in) {
  out.lookups += in.lookups;
  out.hits += in.hits;
  out.misses += in.misses;
  out.miss_empty += in.miss_empty;
  out.miss_range += in.miss_range;
  out.miss_group += in.miss_group;
  out.miss_null_child += in.miss_null_child;
  out.full_fills += in.full_fills;
  out.subnode_fills += in.subnode_fills;
  out.fill_rejects += in.fill_rejects;
  out.redirected_hits += in.redirected_hits;
  out.redirected_invalidations += in.redirected_invalidations;
  out.stale_hits += in.stale_hits;
  out.stale_invalidations += in.stale_invalidations;
  out.invalidations += in.invalidations;
  out.evictions += in.evictions;
  out.entries += in.entries;
  out.bytes += in.bytes;
  out.allocated_bytes += in.allocated_bytes;
  out.lookup_ns += in.lookup_ns;
  out.range_lookup_wall_ns += in.range_lookup_wall_ns;
  out.range_lookup_calls += in.range_lookup_calls;
  out.address_lookup_wall_ns += in.address_lookup_wall_ns;
  out.address_lookup_calls += in.address_lookup_calls;
  out.hit_lookup_ns += in.hit_lookup_ns;
  out.miss_lookup_ns += in.miss_lookup_ns;
}

inline DeftIndexCacheStats collect_cache_stats(
    const std::vector<DeftReplayStream>& streams,
    const DeftIndexCache* shared_cache = nullptr,
    const DeftByteIndexCache* shared_byte_cache = nullptr) {
  if (shared_cache != nullptr) {
    return shared_cache->stats();
  }
  if (shared_byte_cache != nullptr) {
    return shared_byte_cache->stats();
  }
  DeftIndexCacheStats total;
  for (const auto& stream : streams) {
    if (stream.index) add_cache_stats(total, stream.index->cache_stats());
  }
  return total;
}

inline DeftIndexCacheStats cache_stats_delta(const DeftIndexCacheStats& before,
                                      const DeftIndexCacheStats& after) {
  DeftIndexCacheStats delta;
  delta.lookups = after.lookups - before.lookups;
  delta.hits = after.hits - before.hits;
  delta.misses = after.misses - before.misses;
  delta.miss_empty = after.miss_empty - before.miss_empty;
  delta.miss_range = after.miss_range - before.miss_range;
  delta.miss_group = after.miss_group - before.miss_group;
  delta.miss_null_child = after.miss_null_child - before.miss_null_child;
  delta.full_fills = after.full_fills - before.full_fills;
  delta.subnode_fills = after.subnode_fills - before.subnode_fills;
  delta.fill_rejects = after.fill_rejects - before.fill_rejects;
  delta.redirected_hits = after.redirected_hits - before.redirected_hits;
  delta.redirected_invalidations =
      after.redirected_invalidations - before.redirected_invalidations;
  delta.stale_hits = after.stale_hits - before.stale_hits;
  delta.stale_invalidations =
      after.stale_invalidations - before.stale_invalidations;
  delta.invalidations = after.invalidations - before.invalidations;
  delta.evictions = after.evictions - before.evictions;
  delta.entries = after.entries;
  delta.bytes = after.bytes;
  delta.allocated_bytes = after.allocated_bytes;
  delta.lookup_ns = after.lookup_ns - before.lookup_ns;
  delta.range_lookup_wall_ns = after.range_lookup_wall_ns - before.range_lookup_wall_ns;
  delta.range_lookup_calls = after.range_lookup_calls - before.range_lookup_calls;
  delta.address_lookup_wall_ns = after.address_lookup_wall_ns - before.address_lookup_wall_ns;
  delta.address_lookup_calls = after.address_lookup_calls - before.address_lookup_calls;
  delta.hit_lookup_ns = after.hit_lookup_ns - before.hit_lookup_ns;
  delta.miss_lookup_ns = after.miss_lookup_ns - before.miss_lookup_ns;
  return delta;
}

inline void add_tree_stats(DeftTreeStats& out, const DeftTreeStats& in) {
  out.leaf_splits += in.leaf_splits;
  out.internal_splits += in.internal_splits;
  out.root_splits += in.root_splits;
  out.leaf_right_link_follows += in.leaf_right_link_follows;
  out.internal_right_link_follows += in.internal_right_link_follows;
  out.parent_sibling_follows += in.parent_sibling_follows;
  out.parent_recovery_attempts += in.parent_recovery_attempts;
  out.parent_recovery_successes += in.parent_recovery_successes;
  out.parent_recovery_failures += in.parent_recovery_failures;
  out.parent_recovery_budget_exhausted +=
      in.parent_recovery_budget_exhausted;
  out.stale_parent_retries += in.stale_parent_retries;
  out.ancestor_hint_refreshes += in.ancestor_hint_refreshes;
  out.leaf_parent_link_repairs += in.leaf_parent_link_repairs;
  out.internal_parent_link_repairs += in.internal_parent_link_repairs;
  out.parent_duplicate_inserts += in.parent_duplicate_inserts;
  out.parent_owns_child_checks += in.parent_owns_child_checks;
  out.parent_owns_child_true += in.parent_owns_child_true;
  out.parent_owns_child_false += in.parent_owns_child_false;
  out.parent_owns_child_no_parent += in.parent_owns_child_no_parent;
  out.parent_left_slot_present += in.parent_left_slot_present;
  out.parent_left_slot_missing += in.parent_left_slot_missing;
  out.parent_right_child_published += in.parent_right_child_published;
  out.parent_right_child_missing += in.parent_right_child_missing;
  out.parent_missing_left_repair_entered +=
      in.parent_missing_left_repair_entered;
  out.parent_missing_left_repair_succeeded +=
      in.parent_missing_left_repair_succeeded;
  out.parent_missing_left_repair_failed +=
      in.parent_missing_left_repair_failed;
  out.parent_insert_returns += in.parent_insert_returns;
  out.parent_insert_completion_events +=
      in.parent_insert_completion_events;
  out.parent_publication_progress_events +=
      in.parent_publication_progress_events;
  out.parent_insert_no_progress_returns +=
      in.parent_insert_no_progress_returns;
  out.parent_return_root_created += in.parent_return_root_created;
  out.parent_return_right_existing_left_present +=
      in.parent_return_right_existing_left_present;
  out.parent_return_duplicate_separator +=
      in.parent_return_duplicate_separator;
  out.parent_return_new_separator += in.parent_return_new_separator;
  out.parent_authoritative_scans += in.parent_authoritative_scans;
  out.parent_cross_parent_owned_completions +=
      in.parent_cross_parent_owned_completions;
  out.parent_authoritative_conflicts += in.parent_authoritative_conflicts;
  out.parent_monotonic_tag_mismatches +=
      in.parent_monotonic_tag_mismatches;
  out.parent_paired_root_retries += in.parent_paired_root_retries;
  out.exact_update_cas_attempts += in.exact_update_cas_attempts;
  out.exact_update_cas_successes += in.exact_update_cas_successes;
  out.exact_update_cas_failures += in.exact_update_cas_failures;
  out.sx_shared_lock_acquires += in.sx_shared_lock_acquires;
  out.sx_exclusive_lock_acquires += in.sx_exclusive_lock_acquires;
  out.sx_shared_lock_waits += in.sx_shared_lock_waits;
  out.sx_exclusive_lock_waits += in.sx_exclusive_lock_waits;
  out.sx_lock_wait_polls += in.sx_lock_wait_polls;
  out.point_leaf_partial_batches += in.point_leaf_partial_batches;
  out.point_leaf_partial_wqes += in.point_leaf_partial_wqes;
  out.point_leaf_partial_bytes += in.point_leaf_partial_bytes;
  out.scan_leaf_pages += in.scan_leaf_pages;
  out.scan_leaf_candidate_records += in.scan_leaf_candidate_records;
  out.leaf_hash_checks += in.leaf_hash_checks;
  out.leaf_hash_rejects += in.leaf_hash_rejects;
  out.common_slot_searches += in.common_slot_searches;
  out.common_slot_hits += in.common_slot_hits;
  out.common_slot_misses += in.common_slot_misses;
  out.common_slot_stale += in.common_slot_stale;
  out.common_slot_fills += in.common_slot_fills;
  out.common_slot_invalidations += in.common_slot_invalidations;
  out.common_slot_speculative_record_reads +=
      in.common_slot_speculative_record_reads;
  out.common_slot_same_mn_validations += in.common_slot_same_mn_validations;
  out.common_slot_cross_mn_validations += in.common_slot_cross_mn_validations;
  out.common_slot_validation_wqes += in.common_slot_validation_wqes;
  out.common_slot_validation_bytes += in.common_slot_validation_bytes;
  out.common_slot_same_mn_combined_attempts +=
      in.common_slot_same_mn_combined_attempts;
  out.common_slot_same_mn_combined_hits +=
      in.common_slot_same_mn_combined_hits;
  out.common_slot_same_mn_combined_fallbacks +=
      in.common_slot_same_mn_combined_fallbacks;
  out.common_slot_same_mn_combined_wqes +=
      in.common_slot_same_mn_combined_wqes;
  out.common_slot_same_mn_combined_bytes +=
      in.common_slot_same_mn_combined_bytes;
}

inline DeftTreeStats collect_tree_stats(
    const std::vector<DeftReplayStream>& streams) {
  DeftTreeStats total;
  for (const auto& stream : streams) {
    if (stream.index) add_tree_stats(total, stream.index->tree_stats());
  }
  return total;
}

inline DeftTreeStats tree_stats_delta(const DeftTreeStats& before,
                               const DeftTreeStats& after) {
  DeftTreeStats delta;
  delta.leaf_splits = after.leaf_splits - before.leaf_splits;
  delta.internal_splits = after.internal_splits - before.internal_splits;
  delta.root_splits = after.root_splits - before.root_splits;
  delta.leaf_right_link_follows =
      after.leaf_right_link_follows - before.leaf_right_link_follows;
  delta.internal_right_link_follows =
      after.internal_right_link_follows - before.internal_right_link_follows;
  delta.parent_sibling_follows =
      after.parent_sibling_follows - before.parent_sibling_follows;
  delta.parent_recovery_attempts =
      after.parent_recovery_attempts - before.parent_recovery_attempts;
  delta.parent_recovery_successes =
      after.parent_recovery_successes - before.parent_recovery_successes;
  delta.parent_recovery_failures =
      after.parent_recovery_failures - before.parent_recovery_failures;
  delta.parent_recovery_budget_exhausted =
      after.parent_recovery_budget_exhausted -
      before.parent_recovery_budget_exhausted;
  delta.stale_parent_retries =
      after.stale_parent_retries - before.stale_parent_retries;
  delta.ancestor_hint_refreshes =
      after.ancestor_hint_refreshes - before.ancestor_hint_refreshes;
  delta.leaf_parent_link_repairs =
      after.leaf_parent_link_repairs - before.leaf_parent_link_repairs;
  delta.internal_parent_link_repairs =
      after.internal_parent_link_repairs -
      before.internal_parent_link_repairs;
  delta.parent_duplicate_inserts =
      after.parent_duplicate_inserts - before.parent_duplicate_inserts;
  delta.parent_owns_child_checks =
      after.parent_owns_child_checks - before.parent_owns_child_checks;
  delta.parent_owns_child_true =
      after.parent_owns_child_true - before.parent_owns_child_true;
  delta.parent_owns_child_false =
      after.parent_owns_child_false - before.parent_owns_child_false;
  delta.parent_owns_child_no_parent =
      after.parent_owns_child_no_parent - before.parent_owns_child_no_parent;
  delta.parent_left_slot_present =
      after.parent_left_slot_present - before.parent_left_slot_present;
  delta.parent_left_slot_missing =
      after.parent_left_slot_missing - before.parent_left_slot_missing;
  delta.parent_right_child_published =
      after.parent_right_child_published -
      before.parent_right_child_published;
  delta.parent_right_child_missing =
      after.parent_right_child_missing - before.parent_right_child_missing;
  delta.parent_missing_left_repair_entered =
      after.parent_missing_left_repair_entered -
      before.parent_missing_left_repair_entered;
  delta.parent_missing_left_repair_succeeded =
      after.parent_missing_left_repair_succeeded -
      before.parent_missing_left_repair_succeeded;
  delta.parent_missing_left_repair_failed =
      after.parent_missing_left_repair_failed -
      before.parent_missing_left_repair_failed;
  delta.parent_insert_returns =
      after.parent_insert_returns - before.parent_insert_returns;
  delta.parent_insert_completion_events =
      after.parent_insert_completion_events -
      before.parent_insert_completion_events;
  delta.parent_publication_progress_events =
      after.parent_publication_progress_events -
      before.parent_publication_progress_events;
  delta.parent_insert_no_progress_returns =
      after.parent_insert_no_progress_returns -
      before.parent_insert_no_progress_returns;
  delta.parent_return_root_created =
      after.parent_return_root_created - before.parent_return_root_created;
  delta.parent_return_right_existing_left_present =
      after.parent_return_right_existing_left_present -
      before.parent_return_right_existing_left_present;
  delta.parent_return_duplicate_separator =
      after.parent_return_duplicate_separator -
      before.parent_return_duplicate_separator;
  delta.parent_return_new_separator =
      after.parent_return_new_separator - before.parent_return_new_separator;
  delta.parent_authoritative_scans =
      after.parent_authoritative_scans - before.parent_authoritative_scans;
  delta.parent_cross_parent_owned_completions =
      after.parent_cross_parent_owned_completions -
      before.parent_cross_parent_owned_completions;
  delta.parent_authoritative_conflicts =
      after.parent_authoritative_conflicts -
      before.parent_authoritative_conflicts;
  delta.parent_monotonic_tag_mismatches =
      after.parent_monotonic_tag_mismatches -
      before.parent_monotonic_tag_mismatches;
  delta.parent_paired_root_retries =
      after.parent_paired_root_retries - before.parent_paired_root_retries;
  delta.exact_update_cas_attempts =
      after.exact_update_cas_attempts - before.exact_update_cas_attempts;
  delta.exact_update_cas_successes =
      after.exact_update_cas_successes - before.exact_update_cas_successes;
  delta.exact_update_cas_failures =
      after.exact_update_cas_failures - before.exact_update_cas_failures;
  delta.sx_shared_lock_acquires =
      after.sx_shared_lock_acquires - before.sx_shared_lock_acquires;
  delta.sx_exclusive_lock_acquires =
      after.sx_exclusive_lock_acquires - before.sx_exclusive_lock_acquires;
  delta.sx_shared_lock_waits =
      after.sx_shared_lock_waits - before.sx_shared_lock_waits;
  delta.sx_exclusive_lock_waits =
      after.sx_exclusive_lock_waits - before.sx_exclusive_lock_waits;
  delta.sx_lock_wait_polls =
      after.sx_lock_wait_polls - before.sx_lock_wait_polls;
  delta.point_leaf_partial_batches =
      after.point_leaf_partial_batches -
      before.point_leaf_partial_batches;
  delta.point_leaf_partial_wqes =
      after.point_leaf_partial_wqes -
      before.point_leaf_partial_wqes;
  delta.point_leaf_partial_bytes =
      after.point_leaf_partial_bytes -
      before.point_leaf_partial_bytes;
  delta.scan_leaf_pages =
      after.scan_leaf_pages - before.scan_leaf_pages;
  delta.scan_leaf_candidate_records =
      after.scan_leaf_candidate_records -
      before.scan_leaf_candidate_records;
  delta.leaf_hash_checks =
      after.leaf_hash_checks - before.leaf_hash_checks;
  delta.leaf_hash_rejects =
      after.leaf_hash_rejects - before.leaf_hash_rejects;
  delta.common_slot_searches =
      after.common_slot_searches - before.common_slot_searches;
  delta.common_slot_hits = after.common_slot_hits - before.common_slot_hits;
  delta.common_slot_misses =
      after.common_slot_misses - before.common_slot_misses;
  delta.common_slot_stale =
      after.common_slot_stale - before.common_slot_stale;
  delta.common_slot_fills =
      after.common_slot_fills - before.common_slot_fills;
  delta.common_slot_invalidations =
      after.common_slot_invalidations - before.common_slot_invalidations;
  delta.common_slot_speculative_record_reads =
      after.common_slot_speculative_record_reads -
      before.common_slot_speculative_record_reads;
  delta.common_slot_same_mn_validations =
      after.common_slot_same_mn_validations -
      before.common_slot_same_mn_validations;
  delta.common_slot_cross_mn_validations =
      after.common_slot_cross_mn_validations -
      before.common_slot_cross_mn_validations;
  delta.common_slot_validation_wqes =
      after.common_slot_validation_wqes -
      before.common_slot_validation_wqes;
  delta.common_slot_validation_bytes =
      after.common_slot_validation_bytes -
      before.common_slot_validation_bytes;
  delta.common_slot_same_mn_combined_attempts =
      after.common_slot_same_mn_combined_attempts -
      before.common_slot_same_mn_combined_attempts;
  delta.common_slot_same_mn_combined_hits =
      after.common_slot_same_mn_combined_hits -
      before.common_slot_same_mn_combined_hits;
  delta.common_slot_same_mn_combined_fallbacks =
      after.common_slot_same_mn_combined_fallbacks -
      before.common_slot_same_mn_combined_fallbacks;
  delta.common_slot_same_mn_combined_wqes =
      after.common_slot_same_mn_combined_wqes -
      before.common_slot_same_mn_combined_wqes;
  delta.common_slot_same_mn_combined_bytes =
      after.common_slot_same_mn_combined_bytes -
      before.common_slot_same_mn_combined_bytes;
  return delta;
}

inline void add_record_stats(DeftRecordStoreStats& out,
                      const DeftRecordStoreStats& in) {
  out.records_written += in.records_written;
  out.record_bytes_written += in.record_bytes_written;
  out.records_read += in.records_read;
  out.record_bytes_read += in.record_bytes_read;
  out.header_probes += in.header_probes;
  out.tail_reads += in.tail_reads;
  out.key_prefix_reads += in.key_prefix_reads;
  out.key_prefix_bytes += in.key_prefix_bytes;
  out.key_tail_reads += in.key_tail_reads;
  out.key_tail_bytes += in.key_tail_bytes;
  out.record_batch_calls += in.record_batch_calls;
  out.record_batch_records += in.record_batch_records;
  out.record_batch_doorbells += in.record_batch_doorbells;
}

inline DeftRecordStoreStats collect_record_stats(
    const std::vector<DeftReplayStream>& streams) {
  DeftRecordStoreStats total;
  for (const auto& stream : streams) {
    if (stream.index)
      add_record_stats(total, stream.index->record_store_stats());
  }
  return total;
}

inline void add_rdma_stats(DeftRdmaStats& out, const DeftRdmaStats& in) {
  out.read_completion_groups += in.read_completion_groups;
  out.write_completion_groups += in.write_completion_groups;
  out.atomic_completion_groups += in.atomic_completion_groups;
  out.dependent_address_stages += in.dependent_address_stages;
  out.read_ops += in.read_ops;
  out.read_bytes += in.read_bytes;
  out.read_doorbell_batches += in.read_doorbell_batches;
  out.read_doorbell_wqes += in.read_doorbell_wqes;
  out.read_doorbell_bytes += in.read_doorbell_bytes;
  out.faa_read_batches += in.faa_read_batches;
  out.faa_read_wqes += in.faa_read_wqes;
  out.write_ops += in.write_ops;
  out.write_bytes += in.write_bytes;
  out.pure_read_ops += in.pure_read_ops;
  out.pure_write_ops += in.pure_write_ops;
  out.cas_ops += in.cas_ops;
  out.cas_mask_ops += in.cas_mask_ops;
  out.faa_ops += in.faa_ops;
  out.faa_mask_ops += in.faa_mask_ops;
#define DEFT_ADD_PURPOSE(field) out.field += in.field
  DEFT_ADD_PURPOSE(metadata_read_ops);
  DEFT_ADD_PURPOSE(metadata_read_bytes);
  DEFT_ADD_PURPOSE(page_read_ops);
  DEFT_ADD_PURPOSE(page_read_bytes);
  DEFT_ADD_PURPOSE(record_read_ops);
  DEFT_ADD_PURPOSE(record_read_bytes);
  DEFT_ADD_PURPOSE(metadata_write_ops);
  DEFT_ADD_PURPOSE(metadata_write_bytes);
  DEFT_ADD_PURPOSE(page_write_ops);
  DEFT_ADD_PURPOSE(page_write_bytes);
  DEFT_ADD_PURPOSE(record_write_ops);
  DEFT_ADD_PURPOSE(record_write_bytes);
  DEFT_ADD_PURPOSE(lock_atomic_ops);
  DEFT_ADD_PURPOSE(publish_atomic_ops);
  DEFT_ADD_PURPOSE(other_atomic_ops);
  DEFT_ADD_PURPOSE(remote_alloc_ops);
  DEFT_ADD_PURPOSE(remote_alloc_bytes);
  DEFT_ADD_PURPOSE(page_alloc_ops);
  DEFT_ADD_PURPOSE(page_alloc_bytes);
#undef DEFT_ADD_PURPOSE
  for (size_t i = 0; i < DeftRdmaStats::kMaxMemoryNodes; ++i) {
    out.read_ops_by_mn[i] += in.read_ops_by_mn[i];
    out.read_bytes_by_mn[i] += in.read_bytes_by_mn[i];
    out.write_ops_by_mn[i] += in.write_ops_by_mn[i];
    out.write_bytes_by_mn[i] += in.write_bytes_by_mn[i];
    out.atomic_ops_by_mn[i] += in.atomic_ops_by_mn[i];
    out.remote_alloc_ops_by_mn[i] += in.remote_alloc_ops_by_mn[i];
    out.remote_alloc_bytes_by_mn[i] += in.remote_alloc_bytes_by_mn[i];
  }
}

inline DeftRdmaStats collect_rdma_stats(const std::vector<DeftReplayStream>& streams) {
  DeftRdmaStats total;
  for (const auto& stream : streams)
    if (stream.client) add_rdma_stats(total, stream.client->rdma_ctx()->stats());
  return total;
}

inline DeftRdmaStats rdma_stats_delta(const DeftRdmaStats& before,
                               const DeftRdmaStats& after) {
  DeftRdmaStats out;
#define DEFT_RDMA_DELTA(field) out.field = after.field - before.field
  DEFT_RDMA_DELTA(read_completion_groups);
  DEFT_RDMA_DELTA(write_completion_groups);
  DEFT_RDMA_DELTA(atomic_completion_groups);
  DEFT_RDMA_DELTA(dependent_address_stages);
  DEFT_RDMA_DELTA(read_ops); DEFT_RDMA_DELTA(read_bytes);
  DEFT_RDMA_DELTA(read_doorbell_batches); DEFT_RDMA_DELTA(read_doorbell_wqes);
  DEFT_RDMA_DELTA(read_doorbell_bytes); DEFT_RDMA_DELTA(faa_read_batches);
  DEFT_RDMA_DELTA(faa_read_wqes); DEFT_RDMA_DELTA(write_ops);
  DEFT_RDMA_DELTA(write_bytes); DEFT_RDMA_DELTA(pure_read_ops);
  DEFT_RDMA_DELTA(pure_write_ops); DEFT_RDMA_DELTA(cas_ops);
  DEFT_RDMA_DELTA(cas_mask_ops); DEFT_RDMA_DELTA(faa_ops);
  DEFT_RDMA_DELTA(faa_mask_ops);
  DEFT_RDMA_DELTA(metadata_read_ops); DEFT_RDMA_DELTA(metadata_read_bytes);
  DEFT_RDMA_DELTA(page_read_ops); DEFT_RDMA_DELTA(page_read_bytes);
  DEFT_RDMA_DELTA(record_read_ops); DEFT_RDMA_DELTA(record_read_bytes);
  DEFT_RDMA_DELTA(metadata_write_ops); DEFT_RDMA_DELTA(metadata_write_bytes);
  DEFT_RDMA_DELTA(page_write_ops); DEFT_RDMA_DELTA(page_write_bytes);
  DEFT_RDMA_DELTA(record_write_ops); DEFT_RDMA_DELTA(record_write_bytes);
  DEFT_RDMA_DELTA(lock_atomic_ops); DEFT_RDMA_DELTA(publish_atomic_ops);
  DEFT_RDMA_DELTA(other_atomic_ops);
  DEFT_RDMA_DELTA(remote_alloc_ops); DEFT_RDMA_DELTA(remote_alloc_bytes);
  DEFT_RDMA_DELTA(page_alloc_ops); DEFT_RDMA_DELTA(page_alloc_bytes);
#undef DEFT_RDMA_DELTA
  for (size_t i = 0; i < DeftRdmaStats::kMaxMemoryNodes; ++i) {
    out.read_ops_by_mn[i] =
        after.read_ops_by_mn[i] - before.read_ops_by_mn[i];
    out.read_bytes_by_mn[i] =
        after.read_bytes_by_mn[i] - before.read_bytes_by_mn[i];
    out.write_ops_by_mn[i] =
        after.write_ops_by_mn[i] - before.write_ops_by_mn[i];
    out.write_bytes_by_mn[i] =
        after.write_bytes_by_mn[i] - before.write_bytes_by_mn[i];
    out.atomic_ops_by_mn[i] =
        after.atomic_ops_by_mn[i] - before.atomic_ops_by_mn[i];
    out.remote_alloc_ops_by_mn[i] =
        after.remote_alloc_ops_by_mn[i] - before.remote_alloc_ops_by_mn[i];
    out.remote_alloc_bytes_by_mn[i] =
        after.remote_alloc_bytes_by_mn[i] -
        before.remote_alloc_bytes_by_mn[i];
  }
  return out;
}

inline DeftRecordStoreStats record_stats_delta(const DeftRecordStoreStats& before,
                                        const DeftRecordStoreStats& after) {
  DeftRecordStoreStats out;
  out.records_written = after.records_written - before.records_written;
  out.record_bytes_written =
      after.record_bytes_written - before.record_bytes_written;
  out.records_read = after.records_read - before.records_read;
  out.record_bytes_read = after.record_bytes_read - before.record_bytes_read;
  out.header_probes = after.header_probes - before.header_probes;
  out.tail_reads = after.tail_reads - before.tail_reads;
  out.key_prefix_reads = after.key_prefix_reads - before.key_prefix_reads;
  out.key_prefix_bytes = after.key_prefix_bytes - before.key_prefix_bytes;
  out.key_tail_reads = after.key_tail_reads - before.key_tail_reads;
  out.key_tail_bytes = after.key_tail_bytes - before.key_tail_bytes;
  out.record_batch_calls =
      after.record_batch_calls - before.record_batch_calls;
  out.record_batch_records =
      after.record_batch_records - before.record_batch_records;
  out.record_batch_doorbells =
      after.record_batch_doorbells - before.record_batch_doorbells;
  return out;
}

inline DeftLocalLockStats local_lock_stats_delta(
    const DeftLocalLockStats& before, const DeftLocalLockStats& after) {
  DeftLocalLockStats delta;
  delta.read_acquires = after.read_acquires - before.read_acquires;
  delta.read_delegations =
      after.read_delegations - before.read_delegations;
  delta.read_conflicts = after.read_conflicts - before.read_conflicts;
  delta.write_acquires = after.write_acquires - before.write_acquires;
  delta.write_delegations =
      after.write_delegations - before.write_delegations;
  delta.write_conflicts = after.write_conflicts - before.write_conflicts;
  delta.write_combines = after.write_combines - before.write_combines;
  delta.write_hash_conflicts =
      after.write_hash_conflicts - before.write_hash_conflicts;
  return delta;
}
}  // namespace dmindex::replay::deft_driver
