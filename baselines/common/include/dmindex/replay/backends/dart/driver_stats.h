#pragma once
#include "dart/dart_index.h"
#include "dart/dart_options.h"
#include "dmindex/replay/backends/dwtree/trace_stats.h"
#include "dmindex/runtime/adapters/dart/driver_coordination.h"
#include <algorithm>
#include <vector>
namespace dmindex::replay::dart_driver {
using index_bench::dart::DartRdmaStats;
using index_bench::dart::DartTreeStats;
using index_bench::dart::kDartGrowLatencyBucketCount;
using index_bench::dart::kDartGrowTransitionCount;
using dmindex::runtime::dart_driver::DartReplayStream;
using index_test::TraceReplayStats;
using index_test::TraceVerifyStats;
struct DartRuntimeStats {
  DartRdmaStats rdma;
  DartTreeStats tree;
};

struct WorkerResult {
  uint32_t thread_id = 0;
  int32_t cpu_id = -1;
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
  DartRuntimeStats runtime;
};

struct VerifyPhaseStats {
  TraceVerifyStats total;
  double elapsed_s = 0.0;
  DartRuntimeStats runtime;
};

inline TraceReplayStats add_stats(const TraceReplayStats& a, const TraceReplayStats& b) {
  TraceReplayStats out = a;
  out.latency_samples.insert(out.latency_samples.end(), b.latency_samples.begin(), b.latency_samples.end());
  out.insert_ops += b.insert_ops;
  out.read_ops += b.read_ops;
  out.update_ops += b.update_ops;
  out.delete_ops += b.delete_ops;
  out.merge_ops += b.merge_ops;
  out.scan_ops += b.scan_ops;
  out.request_bytes += b.request_bytes;
  out.response_bytes += b.response_bytes;
  out.missing_reads += b.missing_reads;
  out.mismatched_reads += b.mismatched_reads;
  out.scanned_records += b.scanned_records;
  out.short_scans += b.short_scans;
  out.scan_order_violations += b.scan_order_violations;
  out.scan_lower_bound_violations += b.scan_lower_bound_violations;
  out.scan_key_decode_failures += b.scan_key_decode_failures;
  out.scan_value_checks += b.scan_value_checks;
  out.scan_value_mismatches += b.scan_value_mismatches;
  out.loop_ops += b.loop_ops;
  out.loop_ns += b.loop_ns;
  return out;
}

inline void accumulate_stats(TraceReplayStats& dst, const TraceReplayStats& src) {
  dst = add_stats(dst, src);
}

inline DartRdmaStats add_stats(const DartRdmaStats& a, const DartRdmaStats& b) {
  DartRdmaStats out = a;
  out.read_ops += b.read_ops;
  out.read_bytes += b.read_bytes;
  out.write_ops += b.write_ops;
  out.write_bytes += b.write_bytes;
  out.cas_ops += b.cas_ops;
  out.cas_success += b.cas_success;
  out.cas_fail += b.cas_fail;
  out.faa_ops += b.faa_ops;
  out.doorbell_read_batches += b.doorbell_read_batches;
  out.doorbell_read_ops += b.doorbell_read_ops;
  out.dependent_address_stages += b.dependent_address_stages;
  out.doorbell_internal_read_ops += b.doorbell_internal_read_ops;
  out.doorbell_leaf_record_read_ops += b.doorbell_leaf_record_read_ops;
  out.doorbell_parent_slot_read_ops += b.doorbell_parent_slot_read_ops;
  out.doorbell_other_read_ops += b.doorbell_other_read_ops;
  out.doorbell_internal_only_batches += b.doorbell_internal_only_batches;
  out.doorbell_leaf_only_batches += b.doorbell_leaf_only_batches;
  out.doorbell_parent_slot_only_batches +=
      b.doorbell_parent_slot_only_batches;
  out.doorbell_mixed_batches += b.doorbell_mixed_batches;
  out.doorbell_other_only_batches += b.doorbell_other_only_batches;
  out.internal_read_ops += b.internal_read_ops;
  out.internal_read_bytes += b.internal_read_bytes;
  out.leaf_record_read_ops += b.leaf_record_read_ops;
  out.leaf_record_read_bytes += b.leaf_record_read_bytes;
  out.parent_slot_read_ops += b.parent_slot_read_ops;
  out.internal_write_ops += b.internal_write_ops;
  out.internal_write_bytes += b.internal_write_bytes;
  out.record_write_ops += b.record_write_ops;
  out.record_write_bytes += b.record_write_bytes;
  out.lock_cas_ops += b.lock_cas_ops;
  out.publish_cas_ops += b.publish_cas_ops;
  out.remote_alloc_ops += b.remote_alloc_ops;
  out.remote_alloc_requested_bytes += b.remote_alloc_requested_bytes;
  out.remote_alloc_aligned_bytes += b.remote_alloc_aligned_bytes;
  for (size_t i = 0; i < DartRdmaStats::kMaxMemoryNodes; ++i) {
    out.read_ops_by_mem[i] += b.read_ops_by_mem[i];
    out.read_bytes_by_mem[i] += b.read_bytes_by_mem[i];
    out.write_ops_by_mem[i] += b.write_ops_by_mem[i];
    out.write_bytes_by_mem[i] += b.write_bytes_by_mem[i];
    out.remote_alloc_ops_by_mem[i] += b.remote_alloc_ops_by_mem[i];
    out.remote_alloc_aligned_bytes_by_mem[i] +=
        b.remote_alloc_aligned_bytes_by_mem[i];
  }
  out.internal_alloc_ops += b.internal_alloc_ops;
  out.internal_alloc_requested_bytes += b.internal_alloc_requested_bytes;
  out.internal_alloc_aligned_bytes += b.internal_alloc_aligned_bytes;
  out.leaf_alloc_ops += b.leaf_alloc_ops;
  out.leaf_alloc_requested_bytes += b.leaf_alloc_requested_bytes;
  out.leaf_alloc_aligned_bytes += b.leaf_alloc_aligned_bytes;
  return out;
}

inline DartRdmaStats sub_stats(const DartRdmaStats& after,
                        const DartRdmaStats& before) {
  DartRdmaStats out;
  out.read_ops = after.read_ops - before.read_ops;
  out.read_bytes = after.read_bytes - before.read_bytes;
  out.write_ops = after.write_ops - before.write_ops;
  out.write_bytes = after.write_bytes - before.write_bytes;
  out.cas_ops = after.cas_ops - before.cas_ops;
  out.cas_success = after.cas_success - before.cas_success;
  out.cas_fail = after.cas_fail - before.cas_fail;
  out.faa_ops = after.faa_ops - before.faa_ops;
  out.doorbell_read_batches =
      after.doorbell_read_batches - before.doorbell_read_batches;
  out.doorbell_read_ops =
      after.doorbell_read_ops - before.doorbell_read_ops;
  out.dependent_address_stages =
      after.dependent_address_stages - before.dependent_address_stages;
  out.doorbell_internal_read_ops =
      after.doorbell_internal_read_ops - before.doorbell_internal_read_ops;
  out.doorbell_leaf_record_read_ops =
      after.doorbell_leaf_record_read_ops -
      before.doorbell_leaf_record_read_ops;
  out.doorbell_parent_slot_read_ops =
      after.doorbell_parent_slot_read_ops -
      before.doorbell_parent_slot_read_ops;
  out.doorbell_other_read_ops =
      after.doorbell_other_read_ops - before.doorbell_other_read_ops;
  out.doorbell_internal_only_batches =
      after.doorbell_internal_only_batches -
      before.doorbell_internal_only_batches;
  out.doorbell_leaf_only_batches =
      after.doorbell_leaf_only_batches -
      before.doorbell_leaf_only_batches;
  out.doorbell_parent_slot_only_batches =
      after.doorbell_parent_slot_only_batches -
      before.doorbell_parent_slot_only_batches;
  out.doorbell_mixed_batches =
      after.doorbell_mixed_batches - before.doorbell_mixed_batches;
  out.doorbell_other_only_batches =
      after.doorbell_other_only_batches -
      before.doorbell_other_only_batches;
  out.internal_read_ops = after.internal_read_ops - before.internal_read_ops;
  out.internal_read_bytes = after.internal_read_bytes - before.internal_read_bytes;
  out.leaf_record_read_ops = after.leaf_record_read_ops - before.leaf_record_read_ops;
  out.leaf_record_read_bytes = after.leaf_record_read_bytes - before.leaf_record_read_bytes;
  out.parent_slot_read_ops = after.parent_slot_read_ops - before.parent_slot_read_ops;
  out.internal_write_ops = after.internal_write_ops - before.internal_write_ops;
  out.internal_write_bytes =
      after.internal_write_bytes - before.internal_write_bytes;
  out.record_write_ops = after.record_write_ops - before.record_write_ops;
  out.record_write_bytes = after.record_write_bytes - before.record_write_bytes;
  out.lock_cas_ops = after.lock_cas_ops - before.lock_cas_ops;
  out.publish_cas_ops = after.publish_cas_ops - before.publish_cas_ops;
  out.remote_alloc_ops = after.remote_alloc_ops - before.remote_alloc_ops;
  out.remote_alloc_requested_bytes =
      after.remote_alloc_requested_bytes - before.remote_alloc_requested_bytes;
  out.remote_alloc_aligned_bytes =
      after.remote_alloc_aligned_bytes - before.remote_alloc_aligned_bytes;
  for (size_t i = 0; i < DartRdmaStats::kMaxMemoryNodes; ++i) {
    out.read_ops_by_mem[i] =
        after.read_ops_by_mem[i] - before.read_ops_by_mem[i];
    out.read_bytes_by_mem[i] =
        after.read_bytes_by_mem[i] - before.read_bytes_by_mem[i];
    out.write_ops_by_mem[i] =
        after.write_ops_by_mem[i] - before.write_ops_by_mem[i];
    out.write_bytes_by_mem[i] =
        after.write_bytes_by_mem[i] - before.write_bytes_by_mem[i];
    out.remote_alloc_ops_by_mem[i] =
        after.remote_alloc_ops_by_mem[i] - before.remote_alloc_ops_by_mem[i];
    out.remote_alloc_aligned_bytes_by_mem[i] =
        after.remote_alloc_aligned_bytes_by_mem[i] -
        before.remote_alloc_aligned_bytes_by_mem[i];
  }
  out.internal_alloc_ops =
      after.internal_alloc_ops - before.internal_alloc_ops;
  out.internal_alloc_requested_bytes =
      after.internal_alloc_requested_bytes - before.internal_alloc_requested_bytes;
  out.internal_alloc_aligned_bytes =
      after.internal_alloc_aligned_bytes - before.internal_alloc_aligned_bytes;
  out.leaf_alloc_ops = after.leaf_alloc_ops - before.leaf_alloc_ops;
  out.leaf_alloc_requested_bytes =
      after.leaf_alloc_requested_bytes - before.leaf_alloc_requested_bytes;
  out.leaf_alloc_aligned_bytes =
      after.leaf_alloc_aligned_bytes - before.leaf_alloc_aligned_bytes;
  return out;
}

inline DartTreeStats add_stats(const DartTreeStats& a, const DartTreeStats& b) {
  DartTreeStats out = a;
  out.scan_frontier_lookups += b.scan_frontier_lookups;
  out.scan_frontier_nonempty += b.scan_frontier_nonempty;
  out.scan_frontier_full_successes += b.scan_frontier_full_successes;
  out.scan_frontier_exhausted += b.scan_frontier_exhausted;
  out.scan_exact_leaf_probes += b.scan_exact_leaf_probes;
  out.scan_exact_leaf_hits += b.scan_exact_leaf_hits;
  out.scan_exact_leaf_used += b.scan_exact_leaf_used;
  out.index_cache_probes += b.index_cache_probes;
  out.index_cache_candidates += b.index_cache_candidates;
  out.index_cache_hits += b.index_cache_hits;
  out.index_cache_leaf_hits += b.index_cache_leaf_hits;
  out.index_cache_internal_hits += b.index_cache_internal_hits;
  out.index_cache_misses += b.index_cache_misses;
  out.index_cache_stale += b.index_cache_stale;
  out.index_cache_records += b.index_cache_records;
  out.index_cache_invalidations += b.index_cache_invalidations;
  out.index_cache_prefix_hashes += b.index_cache_prefix_hashes;
  out.index_cache_direct_slot_checks += b.index_cache_direct_slot_checks;
  out.index_cache_direct_fallback_steps +=
      b.index_cache_direct_fallback_steps;
  out.index_cache_radix_nodes += b.index_cache_radix_nodes;
  out.index_cache_radix_edges += b.index_cache_radix_edges;
  out.index_cache_radix_partial_bytes += b.index_cache_radix_partial_bytes;
  for (size_t depth = 0; depth < out.index_cache_hit_depth_hist.size();
       ++depth) {
    out.index_cache_hit_depth_hist[depth] +=
        b.index_cache_hit_depth_hist[depth];
  }
  out.exact_slot_cache_prefix_hashes += b.exact_slot_cache_prefix_hashes;
  out.exact_slot_cache_direct_slot_checks +=
      b.exact_slot_cache_direct_slot_checks;
  out.exact_slot_probes += b.exact_slot_probes;
  out.exact_slot_hits += b.exact_slot_hits;
  out.exact_slot_misses += b.exact_slot_misses;
  out.exact_slot_stale += b.exact_slot_stale;
  out.exact_slot_updates += b.exact_slot_updates;
  out.exact_slot_publish_races += b.exact_slot_publish_races;
  out.exact_update_rebase_attempts += b.exact_update_rebase_attempts;
  out.exact_update_rebase_successes += b.exact_update_rebase_successes;
  out.exact_update_rebase_aborts += b.exact_update_rebase_aborts;
  out.exact_slot_lookup_calls += b.exact_slot_lookup_calls;
  out.exact_slot_lookup_ns += b.exact_slot_lookup_ns;
  out.exact_slot_hit_lookup_ns += b.exact_slot_hit_lookup_ns;
  out.exact_slot_miss_lookup_ns += b.exact_slot_miss_lookup_ns;
  out.skip_table_probes += b.skip_table_probes;
  out.skip_table_hits += b.skip_table_hits;
  out.skip_table_misses += b.skip_table_misses;
  out.start_from_index_cache += b.start_from_index_cache;
  out.start_from_skip_table += b.start_from_skip_table;
  out.start_from_root += b.start_from_root;
  out.fallback_to_root += b.fallback_to_root;
  out.cached_start_retries += b.cached_start_retries;
  out.cached_ancestor_retries += b.cached_ancestor_retries;
  out.cached_start_grow_attempts += b.cached_start_grow_attempts;
  out.cached_retry_lock_contention += b.cached_retry_lock_contention;
  out.cached_retry_empty_slot_races += b.cached_retry_empty_slot_races;
  out.cached_retry_leaf_races += b.cached_retry_leaf_races;
  out.cached_retry_found_leaf_stale += b.cached_retry_found_leaf_stale;
  out.cached_retry_cas_replace_leaf += b.cached_retry_cas_replace_leaf;
  out.cached_retry_structural_races += b.cached_retry_structural_races;
  out.cached_leaf_validations += b.cached_leaf_validations;
  out.cached_leaf_slot_changes += b.cached_leaf_slot_changes;
  out.cached_leaf_owner_invalid += b.cached_leaf_owner_invalid;
  out.cached_leaf_oversized += b.cached_leaf_oversized;
  out.local_key_lock_acquires += b.local_key_lock_acquires;
  out.local_key_lock_waits += b.local_key_lock_waits;
  out.local_key_lock_wait_yields += b.local_key_lock_wait_yields;
  out.local_key_lock_publishers += b.local_key_lock_publishers;
  out.local_key_lock_combined += b.local_key_lock_combined;
  out.local_key_lock_hash_conflicts += b.local_key_lock_hash_conflicts;
  out.index_cache_lookup_calls += b.index_cache_lookup_calls;
  out.index_cache_lookup_ns += b.index_cache_lookup_ns;
  out.index_cache_hit_lookup_ns += b.index_cache_hit_lookup_ns;
  out.index_cache_miss_lookup_ns += b.index_cache_miss_lookup_ns;
  out.scan_leaf_logical_records += b.scan_leaf_logical_records;
  out.scan_leaf_probe_wqes += b.scan_leaf_probe_wqes;
  out.scan_leaf_tail_wqes += b.scan_leaf_tail_wqes;
  out.scan_representative_leaf_records +=
      b.scan_representative_leaf_records;
  for (size_t i = 0; i < out.grow_attempts.size(); ++i) {
    out.grow_attempts[i] += b.grow_attempts[i];
    out.grow_successes[i] += b.grow_successes[i];
    out.grow_attempt_rdma_reads[i] += b.grow_attempt_rdma_reads[i];
    out.grow_attempt_rdma_read_bytes[i] +=
        b.grow_attempt_rdma_read_bytes[i];
    out.grow_attempt_rdma_writes[i] += b.grow_attempt_rdma_writes[i];
    out.grow_attempt_rdma_write_bytes[i] +=
        b.grow_attempt_rdma_write_bytes[i];
    out.grow_attempt_rdma_cas[i] += b.grow_attempt_rdma_cas[i];
    out.grow_attempt_rdma_cas_fail[i] += b.grow_attempt_rdma_cas_fail[i];
    out.grow_lock_contentions[i] += b.grow_lock_contentions[i];
    out.grow_stale_retries[i] += b.grow_stale_retries[i];
    out.grow_publish_failures[i] += b.grow_publish_failures[i];
    out.grow_allocation_failures[i] += b.grow_allocation_failures[i];
    out.grow_redistribution_failures[i] +=
        b.grow_redistribution_failures[i];
    for (size_t bucket = 0; bucket < kDartGrowLatencyBucketCount; ++bucket) {
      out.grow_success_latency_hist[i][bucket] +=
          b.grow_success_latency_hist[i][bucket];
      out.grow_failure_latency_hist[i][bucket] +=
          b.grow_failure_latency_hist[i][bucket];
    }
  }
  out.grow_rdma_reads += b.grow_rdma_reads;
  out.grow_rdma_read_bytes += b.grow_rdma_read_bytes;
  out.grow_rdma_writes += b.grow_rdma_writes;
  out.grow_rdma_write_bytes += b.grow_rdma_write_bytes;
  out.grow_rdma_cas += b.grow_rdma_cas;
  out.grow_entry_freeze_cas += b.grow_entry_freeze_cas;
  out.grow_entry_freeze_cas_fail += b.grow_entry_freeze_cas_fail;
  out.grow_entry_thaw_cas += b.grow_entry_thaw_cas;
  out.grow_entry_thaw_cas_fail += b.grow_entry_thaw_cas_fail;
  out.leaf_collision_splits += b.leaf_collision_splits;
  out.leaf_split_rebase_attempts += b.leaf_split_rebase_attempts;
  out.leaf_split_rebase_successes += b.leaf_split_rebase_successes;
  out.leaf_split_rebase_aborts += b.leaf_split_rebase_aborts;
  out.compressed_prefix_splits += b.compressed_prefix_splits;
  out.express_record_calls += b.express_record_calls;
  out.express_record_attempts += b.express_record_attempts;
  out.express_record_successes += b.express_record_successes;
  out.express_record_failures += b.express_record_failures;
  return out;
}

inline DartTreeStats sub_stats(const DartTreeStats& after,
                        const DartTreeStats& before) {
  DartTreeStats out;
  out.scan_frontier_lookups = after.scan_frontier_lookups - before.scan_frontier_lookups;
  out.scan_frontier_nonempty = after.scan_frontier_nonempty - before.scan_frontier_nonempty;
  out.scan_frontier_full_successes = after.scan_frontier_full_successes - before.scan_frontier_full_successes;
  out.scan_frontier_exhausted = after.scan_frontier_exhausted - before.scan_frontier_exhausted;
  out.scan_exact_leaf_probes = after.scan_exact_leaf_probes - before.scan_exact_leaf_probes;
  out.scan_exact_leaf_hits = after.scan_exact_leaf_hits - before.scan_exact_leaf_hits;
  out.scan_exact_leaf_used = after.scan_exact_leaf_used - before.scan_exact_leaf_used;
  out.index_cache_probes =
      after.index_cache_probes - before.index_cache_probes;
  out.index_cache_candidates =
      after.index_cache_candidates - before.index_cache_candidates;
  out.index_cache_hits = after.index_cache_hits - before.index_cache_hits;
  out.index_cache_leaf_hits =
      after.index_cache_leaf_hits - before.index_cache_leaf_hits;
  out.index_cache_internal_hits =
      after.index_cache_internal_hits - before.index_cache_internal_hits;
  out.index_cache_misses =
      after.index_cache_misses - before.index_cache_misses;
  out.index_cache_stale = after.index_cache_stale - before.index_cache_stale;
  out.index_cache_records =
      after.index_cache_records - before.index_cache_records;
  out.index_cache_invalidations =
      after.index_cache_invalidations - before.index_cache_invalidations;
  out.index_cache_prefix_hashes =
      after.index_cache_prefix_hashes - before.index_cache_prefix_hashes;
  out.index_cache_direct_slot_checks =
      after.index_cache_direct_slot_checks -
      before.index_cache_direct_slot_checks;
  out.index_cache_direct_fallback_steps =
      after.index_cache_direct_fallback_steps -
      before.index_cache_direct_fallback_steps;
  out.index_cache_radix_nodes =
      after.index_cache_radix_nodes - before.index_cache_radix_nodes;
  out.index_cache_radix_edges =
      after.index_cache_radix_edges - before.index_cache_radix_edges;
  out.index_cache_radix_partial_bytes =
      after.index_cache_radix_partial_bytes -
      before.index_cache_radix_partial_bytes;
  for (size_t depth = 0; depth < out.index_cache_hit_depth_hist.size();
       ++depth) {
    out.index_cache_hit_depth_hist[depth] =
        after.index_cache_hit_depth_hist[depth] -
        before.index_cache_hit_depth_hist[depth];
  }
  out.exact_slot_cache_prefix_hashes =
      after.exact_slot_cache_prefix_hashes -
      before.exact_slot_cache_prefix_hashes;
  out.exact_slot_cache_direct_slot_checks =
      after.exact_slot_cache_direct_slot_checks -
      before.exact_slot_cache_direct_slot_checks;
  out.exact_slot_probes = after.exact_slot_probes - before.exact_slot_probes;
  out.exact_slot_hits = after.exact_slot_hits - before.exact_slot_hits;
  out.exact_slot_misses = after.exact_slot_misses - before.exact_slot_misses;
  out.exact_slot_stale = after.exact_slot_stale - before.exact_slot_stale;
  out.exact_slot_updates = after.exact_slot_updates - before.exact_slot_updates;
  out.exact_slot_publish_races =
      after.exact_slot_publish_races - before.exact_slot_publish_races;
  out.exact_update_rebase_attempts =
      after.exact_update_rebase_attempts -
      before.exact_update_rebase_attempts;
  out.exact_update_rebase_successes =
      after.exact_update_rebase_successes -
      before.exact_update_rebase_successes;
  out.exact_update_rebase_aborts =
      after.exact_update_rebase_aborts - before.exact_update_rebase_aborts;
  out.exact_slot_lookup_calls =
      after.exact_slot_lookup_calls - before.exact_slot_lookup_calls;
  out.exact_slot_lookup_ns =
      after.exact_slot_lookup_ns - before.exact_slot_lookup_ns;
  out.exact_slot_hit_lookup_ns =
      after.exact_slot_hit_lookup_ns - before.exact_slot_hit_lookup_ns;
  out.exact_slot_miss_lookup_ns =
      after.exact_slot_miss_lookup_ns - before.exact_slot_miss_lookup_ns;
  out.skip_table_probes = after.skip_table_probes - before.skip_table_probes;
  out.skip_table_hits = after.skip_table_hits - before.skip_table_hits;
  out.skip_table_misses = after.skip_table_misses - before.skip_table_misses;
  out.start_from_index_cache =
      after.start_from_index_cache - before.start_from_index_cache;
  out.start_from_skip_table =
      after.start_from_skip_table - before.start_from_skip_table;
  out.start_from_root = after.start_from_root - before.start_from_root;
  out.fallback_to_root = after.fallback_to_root - before.fallback_to_root;
  out.cached_start_retries =
      after.cached_start_retries - before.cached_start_retries;
  out.cached_ancestor_retries =
      after.cached_ancestor_retries - before.cached_ancestor_retries;
  out.cached_start_grow_attempts =
      after.cached_start_grow_attempts - before.cached_start_grow_attempts;
  out.cached_retry_lock_contention =
      after.cached_retry_lock_contention - before.cached_retry_lock_contention;
  out.cached_retry_empty_slot_races =
      after.cached_retry_empty_slot_races -
      before.cached_retry_empty_slot_races;
  out.cached_retry_leaf_races =
      after.cached_retry_leaf_races - before.cached_retry_leaf_races;
  out.cached_retry_found_leaf_stale =
      after.cached_retry_found_leaf_stale -
      before.cached_retry_found_leaf_stale;
  out.cached_retry_cas_replace_leaf =
      after.cached_retry_cas_replace_leaf -
      before.cached_retry_cas_replace_leaf;
  out.cached_retry_structural_races =
      after.cached_retry_structural_races -
      before.cached_retry_structural_races;
  out.cached_leaf_validations =
      after.cached_leaf_validations - before.cached_leaf_validations;
  out.cached_leaf_slot_changes =
      after.cached_leaf_slot_changes - before.cached_leaf_slot_changes;
  out.cached_leaf_owner_invalid =
      after.cached_leaf_owner_invalid - before.cached_leaf_owner_invalid;
  out.cached_leaf_oversized =
      after.cached_leaf_oversized - before.cached_leaf_oversized;
  out.local_key_lock_acquires =
      after.local_key_lock_acquires - before.local_key_lock_acquires;
  out.local_key_lock_waits =
      after.local_key_lock_waits - before.local_key_lock_waits;
  out.local_key_lock_wait_yields =
      after.local_key_lock_wait_yields -
      before.local_key_lock_wait_yields;
  out.local_key_lock_publishers =
      after.local_key_lock_publishers -
      before.local_key_lock_publishers;
  out.local_key_lock_combined =
      after.local_key_lock_combined -
      before.local_key_lock_combined;
  out.local_key_lock_hash_conflicts =
      after.local_key_lock_hash_conflicts -
      before.local_key_lock_hash_conflicts;
  out.index_cache_lookup_calls = after.index_cache_lookup_calls - before.index_cache_lookup_calls;
  out.index_cache_lookup_ns = after.index_cache_lookup_ns - before.index_cache_lookup_ns;
  out.index_cache_hit_lookup_ns = after.index_cache_hit_lookup_ns - before.index_cache_hit_lookup_ns;
  out.index_cache_miss_lookup_ns = after.index_cache_miss_lookup_ns - before.index_cache_miss_lookup_ns;
  out.scan_leaf_logical_records =
      after.scan_leaf_logical_records - before.scan_leaf_logical_records;
  out.scan_leaf_probe_wqes =
      after.scan_leaf_probe_wqes - before.scan_leaf_probe_wqes;
  out.scan_leaf_tail_wqes =
      after.scan_leaf_tail_wqes - before.scan_leaf_tail_wqes;
  out.scan_representative_leaf_records =
      after.scan_representative_leaf_records -
      before.scan_representative_leaf_records;
  for (size_t i = 0; i < out.grow_attempts.size(); ++i) {
    out.grow_attempts[i] = after.grow_attempts[i] - before.grow_attempts[i];
    out.grow_successes[i] = after.grow_successes[i] - before.grow_successes[i];
    out.grow_attempt_rdma_reads[i] =
        after.grow_attempt_rdma_reads[i] - before.grow_attempt_rdma_reads[i];
    out.grow_attempt_rdma_read_bytes[i] =
        after.grow_attempt_rdma_read_bytes[i] -
        before.grow_attempt_rdma_read_bytes[i];
    out.grow_attempt_rdma_writes[i] =
        after.grow_attempt_rdma_writes[i] - before.grow_attempt_rdma_writes[i];
    out.grow_attempt_rdma_write_bytes[i] =
        after.grow_attempt_rdma_write_bytes[i] -
        before.grow_attempt_rdma_write_bytes[i];
    out.grow_attempt_rdma_cas[i] =
        after.grow_attempt_rdma_cas[i] - before.grow_attempt_rdma_cas[i];
    out.grow_attempt_rdma_cas_fail[i] =
        after.grow_attempt_rdma_cas_fail[i] -
        before.grow_attempt_rdma_cas_fail[i];
    out.grow_lock_contentions[i] =
        after.grow_lock_contentions[i] - before.grow_lock_contentions[i];
    out.grow_stale_retries[i] =
        after.grow_stale_retries[i] - before.grow_stale_retries[i];
    out.grow_publish_failures[i] =
        after.grow_publish_failures[i] - before.grow_publish_failures[i];
    out.grow_allocation_failures[i] =
        after.grow_allocation_failures[i] -
        before.grow_allocation_failures[i];
    out.grow_redistribution_failures[i] =
        after.grow_redistribution_failures[i] -
        before.grow_redistribution_failures[i];
    for (size_t bucket = 0; bucket < kDartGrowLatencyBucketCount; ++bucket) {
      out.grow_success_latency_hist[i][bucket] =
          after.grow_success_latency_hist[i][bucket] -
          before.grow_success_latency_hist[i][bucket];
      out.grow_failure_latency_hist[i][bucket] =
          after.grow_failure_latency_hist[i][bucket] -
          before.grow_failure_latency_hist[i][bucket];
    }
  }
  out.grow_rdma_reads = after.grow_rdma_reads - before.grow_rdma_reads;
  out.grow_rdma_read_bytes = after.grow_rdma_read_bytes - before.grow_rdma_read_bytes;
  out.grow_rdma_writes = after.grow_rdma_writes - before.grow_rdma_writes;
  out.grow_rdma_write_bytes = after.grow_rdma_write_bytes - before.grow_rdma_write_bytes;
  out.grow_rdma_cas = after.grow_rdma_cas - before.grow_rdma_cas;
  out.grow_entry_freeze_cas =
      after.grow_entry_freeze_cas - before.grow_entry_freeze_cas;
  out.grow_entry_freeze_cas_fail =
      after.grow_entry_freeze_cas_fail - before.grow_entry_freeze_cas_fail;
  out.grow_entry_thaw_cas =
      after.grow_entry_thaw_cas - before.grow_entry_thaw_cas;
  out.grow_entry_thaw_cas_fail =
      after.grow_entry_thaw_cas_fail - before.grow_entry_thaw_cas_fail;
  out.leaf_collision_splits =
      after.leaf_collision_splits - before.leaf_collision_splits;
  out.leaf_split_rebase_attempts =
      after.leaf_split_rebase_attempts - before.leaf_split_rebase_attempts;
  out.leaf_split_rebase_successes =
      after.leaf_split_rebase_successes - before.leaf_split_rebase_successes;
  out.leaf_split_rebase_aborts =
      after.leaf_split_rebase_aborts - before.leaf_split_rebase_aborts;
  out.compressed_prefix_splits =
      after.compressed_prefix_splits - before.compressed_prefix_splits;
  out.express_record_calls =
      after.express_record_calls - before.express_record_calls;
  out.express_record_attempts =
      after.express_record_attempts - before.express_record_attempts;
  out.express_record_successes =
      after.express_record_successes - before.express_record_successes;
  out.express_record_failures =
      after.express_record_failures - before.express_record_failures;
  return out;
}

inline DartRuntimeStats add_stats(const DartRuntimeStats& a,
                           const DartRuntimeStats& b) {
  DartRuntimeStats out;
  out.rdma = add_stats(a.rdma, b.rdma);
  out.tree = add_stats(a.tree, b.tree);
  return out;
}

inline DartRuntimeStats sub_stats(const DartRuntimeStats& after,
                           const DartRuntimeStats& before) {
  DartRuntimeStats out;
  out.rdma = sub_stats(after.rdma, before.rdma);
  out.tree = sub_stats(after.tree, before.tree);
  return out;
}

inline DartRuntimeStats collect_runtime_stats(
    const std::vector<DartReplayStream>& streams) {
  DartRuntimeStats total;
  for (const auto& stream : streams) {
    if (stream.client && stream.client->rdma_ctx()) {
      total.rdma = add_stats(total.rdma, stream.client->rdma_ctx()->stats());
    }
    if (stream.tree) {
      total.tree = add_stats(total.tree, stream.tree->stats());
    }
  }
  return total;
}
}  // namespace dmindex::replay::dart_driver
