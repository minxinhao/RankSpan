#include "dmindex/runtime/replay_device.h"
#include "dmindex/benchmark/scan_window_plan.h"
#include "dart/trace_driver.h"
#include "dmindex/replay/backends/dart/driver_phase.h"
#include "dmindex/runtime/adapters/dart/memory_server.h"
#include "dmindex/runtime/adapters/dart/driver_coordination.h"
#include "dart/dart_index.h"
#include "dart/dart_options.h"
#include "dart/dart_rdma_ctx.h"
#include "dart/dart_skip_table.h"
#include "dart/dart_types.h"

#include "aiordma.h"
#include "client_server.h"
#include "storage/index_kv.h"
#include "util.h"
#include "dmindex/replay/backends/dwtree/trace_adapter.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <ctime>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <sched.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
using namespace dmindex::replay::dart_driver;
using dmindex::runtime::dart_server::run_server;
using namespace dmindex::runtime::dart_driver;

using index_bench::ByteKey;
using index_bench::ByteValue;
using index_bench::dart::DartClient;
using index_bench::dart::DartIndex;
using index_bench::dart::DartIndexCache;
using index_bench::dart::DartNodeType;
using index_bench::dart::DartOptions;
using index_bench::dart::DartRdmaCluster;
using index_bench::dart::DartRdmaStats;
using index_bench::dart::DartSkipTable;
using index_bench::dart::DartStructureBucketStats;
using index_bench::dart::DartStructureStats;
using index_bench::dart::DartTree;
using index_bench::dart::DartTreeStats;
using index_bench::dart::encode_fptr;
using index_bench::dart::type_to_size;
using index_bench::dart::kDartGrowLatencyBucketCount;
using index_bench::dart::kDartGrowTransitionCount;
using index_test::TraceReplayStats;
using index_test::TraceVerifyStats;



void configure_skip_table_policy(std::vector<DartReplayStream>& streams,
                                 bool lookup_enabled,
                                 bool maintenance_enabled,
                                 const DartOptions& opts) {
  for (auto& stream : streams) {
    stream.tree->set_skip_table_lookup_enabled(lookup_enabled &&
                                               opts.skip_table_lookup);
    stream.tree->set_skip_table_maintenance_enabled(
        maintenance_enabled && opts.skip_table_maintenance);
  }
}



uint64_t grow_latency_bucket_upper_ns(size_t bucket) {
  if (bucket < 64) return bucket;
  const size_t relative = bucket - 64;
  const unsigned octave = 6 + static_cast<unsigned>(relative / 8);
  const uint64_t sub = relative % 8;
  if (octave >= 63) return std::numeric_limits<uint64_t>::max();
  const uint64_t base = uint64_t{1} << octave;
  return base + ((sub + 1) * base) / 8 - 1;
}

uint64_t grow_latency_percentile_ns(
    const std::array<uint64_t, kDartGrowLatencyBucketCount>& histogram,
    uint64_t numerator, uint64_t denominator) {
  uint64_t total = 0;
  for (uint64_t count : histogram) total += count;
  if (total == 0) return 0;
  const uint64_t target =
      std::max<uint64_t>(1, (total * numerator + denominator - 1) /
                                denominator);
  uint64_t cumulative = 0;
  for (size_t bucket = 0; bucket < histogram.size(); ++bucket) {
    cumulative += histogram[bucket];
    if (cumulative >= target) return grow_latency_bucket_upper_ns(bucket);
  }
  return grow_latency_bucket_upper_ns(histogram.size() - 1);
}

template <size_t N>
void print_csv_array(const char* name, const std::array<uint64_t, N>& values) {
  std::cout << " " << name << "=";
  for (size_t i = 0; i < values.size(); ++i) {
    if (i != 0) std::cout << ",";
    std::cout << values[i];
  }
}

void require_trace_root(const std::string& trace_root, const char* phase_name) {
  if (trace_root.empty()) {
    throw std::invalid_argument(std::string(phase_name) +
                                " trace root is empty");
  }
  std::filesystem::path path(trace_root);
  if (!std::filesystem::exists(path)) {
    throw std::invalid_argument(std::string(phase_name) +
                                " trace root does not exist: " + trace_root);
  }
  if (!std::filesystem::is_directory(path)) {
    throw std::invalid_argument(std::string(phase_name) +
                                " trace root is not a directory: " + trace_root);
  }
}

void validate_trace_files_no_delete(const DartOptions& opts,
                                    const std::string& trace_root,
                                    const char* phase_name) {
  for (uint32_t thread_id = 0; thread_id < opts.thread_per_compute;
       ++thread_id) {
    for (uint32_t coro_id = 0; coro_id < opts.coro_per_thread; ++coro_id) {
      ycsb_trace::GeneratorConfig config;
      config.trace_root = trace_root;
      config.cn_id = opts.machine_id;
      config.thread_id = thread_id;
      config.coro_id = coro_id;
      config.coro_per_thread = opts.coro_per_thread;
      config.key_mode = static_cast<ycsb_trace::KeyMode>(opts.key_mode);
      config.fixed_key_size = opts.fixed_key_size;
      ycsb_trace::TraceGenerator generator;
      std::string error;
      if (!generator.open(config, &error)) {
        throw std::runtime_error(std::string(phase_name) +
                                 " trace preflight failed: " + error);
      }
      if (!ycsb_trace::validate_no_delete_operations(generator, &error)) {
        throw std::runtime_error(error);
      }
    }
  }
}

void print_phase_stats(const std::string& phase_name, uint32_t machine_id,
                       const ReplayPhaseStats& phase,
                       const DartIndexCache* index_cache,
                       const std::vector<DartReplayStream>* streams) {
  const auto& total = phase.total;
  dmindex::replay::print_operation_latency(std::cout, "dart", phase_name, total.latency_samples);
  const double wall_elapsed_s = std::max(phase.elapsed_s, 1e-9);
  const double wall_iops =
      static_cast<double>(total.total_ops()) / wall_elapsed_s;
  const double loop_iops =
      phase.loop_iops_sum > 0.0 ? phase.loop_iops_sum : wall_iops;
  const double loop_elapsed_s =
      phase.max_thread_loop_s > 0.0 ? phase.max_thread_loop_s : wall_elapsed_s;
  const double total_mib_per_s =
      static_cast<double>(total.total_bytes()) / (1024.0 * 1024.0) /
      loop_elapsed_s;
  uint64_t express_cache_capacity_bytes = 0;
  uint64_t express_cache_used_bytes = 0;
  if (streams != nullptr) {
    for (const auto& stream : *streams) {
      if (!stream.skip_table) continue;
      express_cache_capacity_bytes +=
          stream.skip_table->hot_cache_capacity_bytes();
      express_cache_used_bytes += stream.skip_table->hot_cache_used_bytes();
    }
  }

  std::cout << "DART " << phase_name << " trace ok"
            << " cn=" << machine_id
            << " insert=" << total.insert_ops
            << " read=" << total.read_ops
            << " update=" << total.update_ops
            << " delete=" << total.delete_ops
            << " merge=" << total.merge_ops
            << " scan=" << total.scan_ops
            << " wall_s=" << wall_elapsed_s
            << " loop_s=" << loop_elapsed_s
            << " iops=" << loop_iops
            << " wall_iops=" << wall_iops
            << " mib_per_s=" << total_mib_per_s
            << " req_mib="
            << (static_cast<double>(total.request_bytes) / (1024.0 * 1024.0))
            << " resp_mib="
            << (static_cast<double>(total.response_bytes) / (1024.0 * 1024.0))
            << " missing_reads=" << total.missing_reads
            << " mismatched_reads=" << total.mismatched_reads
            << " scanned_records=" << total.scanned_records
            << " short_scans=" << total.short_scans
            << " scan_order_violations=" << total.scan_order_violations
            << " scan_lower_bound_violations="
            << total.scan_lower_bound_violations
            << " scan_key_decode_failures="
            << total.scan_key_decode_failures
            << " scan_value_checks=" << total.scan_value_checks
            << " scan_value_mismatches=" << total.scan_value_mismatches
            << " loop_ops=" << total.loop_ops
            << " process_cpu_s=" << phase.cpu_s
            << " process_cpu_ns_per_op="
            << (total.total_ops() == 0
                    ? 0.0
                    : phase.cpu_s * 1e9 /
                          static_cast<double>(total.total_ops()))
            << " average_cpu_cores=" << phase.cpu_s / wall_elapsed_s
            << " scan_frontier_lookups=" << phase.runtime.tree.scan_frontier_lookups
            << " scan_frontier_nonempty=" << phase.runtime.tree.scan_frontier_nonempty
            << " scan_frontier_full_successes=" << phase.runtime.tree.scan_frontier_full_successes
            << " scan_frontier_exhausted=" << phase.runtime.tree.scan_frontier_exhausted
            << " scan_exact_leaf_probes=" << phase.runtime.tree.scan_exact_leaf_probes
            << " scan_exact_leaf_hits=" << phase.runtime.tree.scan_exact_leaf_hits
            << " scan_exact_leaf_used=" << phase.runtime.tree.scan_exact_leaf_used
            << " index_cache_probes=" << phase.runtime.tree.index_cache_probes
            << " index_cache_candidates="
            << phase.runtime.tree.index_cache_candidates
            << " index_cache_hits=" << phase.runtime.tree.index_cache_hits
            << " index_cache_leaf_hits="
            << phase.runtime.tree.index_cache_leaf_hits
            << " index_cache_internal_hits="
            << phase.runtime.tree.index_cache_internal_hits
            << " index_cache_misses=" << phase.runtime.tree.index_cache_misses
            << " index_cache_stale=" << phase.runtime.tree.index_cache_stale
            << " index_cache_records=" << phase.runtime.tree.index_cache_records
            << " index_cache_invalidations="
            << phase.runtime.tree.index_cache_invalidations
            << " index_cache_prefix_hashes="
            << phase.runtime.tree.index_cache_prefix_hashes
            << " index_cache_direct_slot_checks="
            << phase.runtime.tree.index_cache_direct_slot_checks
            << " index_cache_direct_fallback_steps="
            << phase.runtime.tree.index_cache_direct_fallback_steps
            << " index_cache_radix_nodes="
            << phase.runtime.tree.index_cache_radix_nodes
            << " index_cache_radix_edges="
            << phase.runtime.tree.index_cache_radix_edges
            << " index_cache_radix_partial_bytes="
            << phase.runtime.tree.index_cache_radix_partial_bytes
            << " index_cache_hit_depth_hist=";
  bool first_cache_depth = true;
  for (size_t depth = 0;
       depth < phase.runtime.tree.index_cache_hit_depth_hist.size(); ++depth) {
    const uint64_t count =
        phase.runtime.tree.index_cache_hit_depth_hist[depth];
    if (count == 0) continue;
    std::cout << (first_cache_depth ? "" : ",") << depth << ":" << count;
    first_cache_depth = false;
  }
  std::cout
            << " exact_slot_cache_prefix_hashes="
            << phase.runtime.tree.exact_slot_cache_prefix_hashes
            << " exact_slot_cache_direct_slot_checks="
            << phase.runtime.tree.exact_slot_cache_direct_slot_checks
            << " exact_slot_probes=" << phase.runtime.tree.exact_slot_probes
            << " exact_slot_hits=" << phase.runtime.tree.exact_slot_hits
            << " exact_slot_misses=" << phase.runtime.tree.exact_slot_misses
            << " exact_slot_stale=" << phase.runtime.tree.exact_slot_stale
            << " exact_slot_updates=" << phase.runtime.tree.exact_slot_updates
            << " exact_slot_publish_races="
            << phase.runtime.tree.exact_slot_publish_races
            << " exact_update_rebase_attempts="
            << phase.runtime.tree.exact_update_rebase_attempts
            << " exact_update_rebase_successes="
            << phase.runtime.tree.exact_update_rebase_successes
            << " exact_update_rebase_aborts="
            << phase.runtime.tree.exact_update_rebase_aborts
            << " exact_slot_lookup_calls="
            << phase.runtime.tree.exact_slot_lookup_calls
            << " exact_slot_lookup_ns="
            << phase.runtime.tree.exact_slot_lookup_ns
            << " exact_slot_hit_lookup_ns="
            << phase.runtime.tree.exact_slot_hit_lookup_ns
            << " exact_slot_miss_lookup_ns="
            << phase.runtime.tree.exact_slot_miss_lookup_ns
            << " index_cache_capacity_bytes="
            << (index_cache ? index_cache->capacity_bytes() : 0)
            << " index_cache_exact_capacity_bytes="
            << (index_cache ? index_cache->exact_capacity_bytes() : 0)
            << " index_cache_internal_capacity_bytes="
            << (index_cache ? index_cache->internal_capacity_bytes() : 0)
            << " index_cache_used_bytes="
            << (index_cache ? index_cache->used_bytes() : 0)
            << " index_cache_allocated_bytes="
            << (index_cache ? index_cache->allocated_bytes() : 0)
            << " index_cache_valid_entries="
            << (index_cache ? index_cache->valid_entries() : 0)
            << " index_cache_radix_mode="
            << (index_cache && index_cache->radix_mode() ? 1 : 0)
            << " express_cache_capacity_bytes="
            << express_cache_capacity_bytes
            << " express_cache_used_bytes=" << express_cache_used_bytes
            << " skip_table_probes=" << phase.runtime.tree.skip_table_probes
            << " skip_table_hits=" << phase.runtime.tree.skip_table_hits
            << " skip_table_misses=" << phase.runtime.tree.skip_table_misses
            << " start_index_cache="
            << phase.runtime.tree.start_from_index_cache
            << " start_skip_table=" << phase.runtime.tree.start_from_skip_table
            << " start_root=" << phase.runtime.tree.start_from_root
            << " fallback_root=" << phase.runtime.tree.fallback_to_root
            << " cached_start_retries="
            << phase.runtime.tree.cached_start_retries
            << " cached_ancestor_retries="
            << phase.runtime.tree.cached_ancestor_retries
            << " cached_start_grow_attempts="
            << phase.runtime.tree.cached_start_grow_attempts
            << " cached_retry_lock_contention="
            << phase.runtime.tree.cached_retry_lock_contention
            << " cached_retry_empty_slot_races="
            << phase.runtime.tree.cached_retry_empty_slot_races
            << " cached_retry_leaf_races="
            << phase.runtime.tree.cached_retry_leaf_races
            << " cached_retry_found_leaf_stale="
            << phase.runtime.tree.cached_retry_found_leaf_stale
            << " cached_retry_cas_replace_leaf="
            << phase.runtime.tree.cached_retry_cas_replace_leaf
            << " cached_leaf_validations="
            << phase.runtime.tree.cached_leaf_validations
            << " cached_leaf_slot_changes="
            << phase.runtime.tree.cached_leaf_slot_changes
            << " cached_leaf_owner_invalid="
            << phase.runtime.tree.cached_leaf_owner_invalid
            << " cached_leaf_oversized="
            << phase.runtime.tree.cached_leaf_oversized
            << " local_key_lock_acquires="
            << phase.runtime.tree.local_key_lock_acquires
            << " local_key_lock_waits="
            << phase.runtime.tree.local_key_lock_waits
            << " local_key_lock_wait_yields="
            << phase.runtime.tree.local_key_lock_wait_yields
            << " local_key_lock_publishers="
            << phase.runtime.tree.local_key_lock_publishers
            << " local_key_lock_combined="
            << phase.runtime.tree.local_key_lock_combined
            << " local_key_lock_hash_conflicts="
            << phase.runtime.tree.local_key_lock_hash_conflicts
            << " cached_retry_structural_races="
            << phase.runtime.tree.cached_retry_structural_races
            << " index_cache_lookup_calls=" << phase.runtime.tree.index_cache_lookup_calls
            << " index_cache_lookup_ns=" << phase.runtime.tree.index_cache_lookup_ns
            << " index_cache_hit_lookup_ns="
            << phase.runtime.tree.index_cache_hit_lookup_ns
            << " index_cache_miss_lookup_ns="
            << phase.runtime.tree.index_cache_miss_lookup_ns
            << " grow_attempts="
            << phase.runtime.tree.grow_attempts[0] << ","
            << phase.runtime.tree.grow_attempts[1] << ","
            << phase.runtime.tree.grow_attempts[2] << ","
            << phase.runtime.tree.grow_attempts[3] << ","
            << phase.runtime.tree.grow_attempts[4] << ","
            << phase.runtime.tree.grow_attempts[5]
            << " grow_successes="
            << phase.runtime.tree.grow_successes[0] << ","
            << phase.runtime.tree.grow_successes[1] << ","
            << phase.runtime.tree.grow_successes[2] << ","
            << phase.runtime.tree.grow_successes[3] << ","
            << phase.runtime.tree.grow_successes[4] << ","
            << phase.runtime.tree.grow_successes[5]
            << " grow_transition_order=4-8,8-16,16-32,32-64,64-128,128-256"
            << " grow_rdma_reads=" << phase.runtime.tree.grow_rdma_reads
            << " grow_rdma_read_bytes=" << phase.runtime.tree.grow_rdma_read_bytes
            << " grow_rdma_writes=" << phase.runtime.tree.grow_rdma_writes
            << " grow_rdma_write_bytes=" << phase.runtime.tree.grow_rdma_write_bytes
            << " grow_rdma_cas=" << phase.runtime.tree.grow_rdma_cas
            << " grow_entry_freeze_cas="
            << phase.runtime.tree.grow_entry_freeze_cas
            << " grow_entry_freeze_cas_fail="
            << phase.runtime.tree.grow_entry_freeze_cas_fail
            << " grow_entry_thaw_cas="
            << phase.runtime.tree.grow_entry_thaw_cas
            << " grow_entry_thaw_cas_fail="
            << phase.runtime.tree.grow_entry_thaw_cas_fail
            << " leaf_collision_splits="
            << phase.runtime.tree.leaf_collision_splits
            << " leaf_split_rebase_attempts="
            << phase.runtime.tree.leaf_split_rebase_attempts
            << " leaf_split_rebase_successes="
            << phase.runtime.tree.leaf_split_rebase_successes
            << " leaf_split_rebase_aborts="
            << phase.runtime.tree.leaf_split_rebase_aborts
            << " compressed_prefix_splits="
            << phase.runtime.tree.compressed_prefix_splits
            << " express_record_calls="
            << phase.runtime.tree.express_record_calls
            << " express_record_attempts="
            << phase.runtime.tree.express_record_attempts
            << " express_record_successes="
            << phase.runtime.tree.express_record_successes
            << " express_record_failures="
            << phase.runtime.tree.express_record_failures
            << " scan_leaf_logical_records="
            << phase.runtime.tree.scan_leaf_logical_records
            << " scan_leaf_probe_wqes="
            << phase.runtime.tree.scan_leaf_probe_wqes
            << " scan_leaf_tail_wqes="
            << phase.runtime.tree.scan_leaf_tail_wqes
            << " scan_representative_leaf_records="
            << phase.runtime.tree.scan_representative_leaf_records
            << " rdma_reads=" << phase.runtime.rdma.read_ops
            << " rdma_read_bytes=" << phase.runtime.rdma.read_bytes
            << " rdma_writes=" << phase.runtime.rdma.write_ops
            << " rdma_write_bytes=" << phase.runtime.rdma.write_bytes
            << " rdma_cas=" << phase.runtime.rdma.cas_ops
            << " rdma_cas_success=" << phase.runtime.rdma.cas_success
            << " rdma_cas_fail=" << phase.runtime.rdma.cas_fail
            << " rdma_faa=" << phase.runtime.rdma.faa_ops
            << " doorbell_read_batches="
            << phase.runtime.rdma.doorbell_read_batches
            << " doorbell_read_ops=" << phase.runtime.rdma.doorbell_read_ops
            << " dependent_address_stages="
            << phase.runtime.rdma.dependent_address_stages
            << " doorbell_internal_read_ops="
            << phase.runtime.rdma.doorbell_internal_read_ops
            << " doorbell_leaf_record_read_ops="
            << phase.runtime.rdma.doorbell_leaf_record_read_ops
            << " doorbell_parent_slot_read_ops="
            << phase.runtime.rdma.doorbell_parent_slot_read_ops
            << " doorbell_other_read_ops="
            << phase.runtime.rdma.doorbell_other_read_ops
            << " doorbell_internal_only_batches="
            << phase.runtime.rdma.doorbell_internal_only_batches
            << " doorbell_leaf_only_batches="
            << phase.runtime.rdma.doorbell_leaf_only_batches
            << " doorbell_parent_slot_only_batches="
            << phase.runtime.rdma.doorbell_parent_slot_only_batches
            << " doorbell_mixed_batches="
            << phase.runtime.rdma.doorbell_mixed_batches
            << " doorbell_other_only_batches="
            << phase.runtime.rdma.doorbell_other_only_batches
            << " internal_reads=" << phase.runtime.rdma.internal_read_ops
            << " internal_read_bytes=" << phase.runtime.rdma.internal_read_bytes
            << " leaf_record_reads=" << phase.runtime.rdma.leaf_record_read_ops
            << " leaf_record_read_bytes=" << phase.runtime.rdma.leaf_record_read_bytes
            << " parent_slot_reads=" << phase.runtime.rdma.parent_slot_read_ops
            << " internal_writes=" << phase.runtime.rdma.internal_write_ops
            << " internal_write_bytes="
            << phase.runtime.rdma.internal_write_bytes
            << " record_writes=" << phase.runtime.rdma.record_write_ops
            << " record_write_bytes=" << phase.runtime.rdma.record_write_bytes
            << " lock_cas=" << phase.runtime.rdma.lock_cas_ops
            << " publish_cas=" << phase.runtime.rdma.publish_cas_ops
            << " remote_alloc_ops=" << phase.runtime.rdma.remote_alloc_ops
            << " remote_alloc_requested_bytes="
            << phase.runtime.rdma.remote_alloc_requested_bytes
            << " remote_alloc_aligned_bytes="
            << phase.runtime.rdma.remote_alloc_aligned_bytes
            << " internal_alloc_ops="
            << phase.runtime.rdma.internal_alloc_ops
            << " internal_alloc_requested_bytes="
            << phase.runtime.rdma.internal_alloc_requested_bytes
            << " internal_alloc_aligned_bytes="
            << phase.runtime.rdma.internal_alloc_aligned_bytes
            << " leaf_alloc_ops=" << phase.runtime.rdma.leaf_alloc_ops
            << " leaf_alloc_requested_bytes="
            << phase.runtime.rdma.leaf_alloc_requested_bytes
            << " leaf_alloc_aligned_bytes="
            << phase.runtime.rdma.leaf_alloc_aligned_bytes
            << " remote_alloc_ops_by_mem=";
  for (size_t i = 0; i < DartRdmaStats::kMaxMemoryNodes; ++i) {
    if (i != 0) std::cout << ",";
    std::cout << i << ":" << phase.runtime.rdma.remote_alloc_ops_by_mem[i];
  }
  std::cout << " remote_alloc_aligned_bytes_by_mem=";
  for (size_t i = 0; i < DartRdmaStats::kMaxMemoryNodes; ++i) {
    if (i != 0) std::cout << ",";
    std::cout << i << ":"
              << phase.runtime.rdma.remote_alloc_aligned_bytes_by_mem[i];
  }
  std::cout << "\n";

  std::array<uint64_t, kDartGrowTransitionCount> success_p50{};
  std::array<uint64_t, kDartGrowTransitionCount> success_p99{};
  std::array<uint64_t, kDartGrowTransitionCount> failure_p50{};
  std::array<uint64_t, kDartGrowTransitionCount> failure_p99{};
  for (size_t i = 0; i < kDartGrowTransitionCount; ++i) {
    success_p50[i] = grow_latency_percentile_ns(
        phase.runtime.tree.grow_success_latency_hist[i], 50, 100);
    success_p99[i] = grow_latency_percentile_ns(
        phase.runtime.tree.grow_success_latency_hist[i], 99, 100);
    failure_p50[i] = grow_latency_percentile_ns(
        phase.runtime.tree.grow_failure_latency_hist[i], 50, 100);
    failure_p99[i] = grow_latency_percentile_ns(
        phase.runtime.tree.grow_failure_latency_hist[i], 99, 100);
  }
  std::cout << "DART grow_profile phase=" << phase_name
            << " cn=" << machine_id
            << " transition_order=4-8,8-16,16-32,32-64,64-128,128-256";
  print_csv_array("attempts", phase.runtime.tree.grow_attempts);
  print_csv_array("successes", phase.runtime.tree.grow_successes);
  print_csv_array("attempt_reads", phase.runtime.tree.grow_attempt_rdma_reads);
  print_csv_array("attempt_read_bytes",
                  phase.runtime.tree.grow_attempt_rdma_read_bytes);
  print_csv_array("attempt_writes", phase.runtime.tree.grow_attempt_rdma_writes);
  print_csv_array("attempt_write_bytes",
                  phase.runtime.tree.grow_attempt_rdma_write_bytes);
  print_csv_array("attempt_cas", phase.runtime.tree.grow_attempt_rdma_cas);
  print_csv_array("attempt_cas_fail",
                  phase.runtime.tree.grow_attempt_rdma_cas_fail);
  print_csv_array("lock_contentions", phase.runtime.tree.grow_lock_contentions);
  print_csv_array("stale_retries", phase.runtime.tree.grow_stale_retries);
  print_csv_array("publish_failures", phase.runtime.tree.grow_publish_failures);
  print_csv_array("allocation_failures",
                  phase.runtime.tree.grow_allocation_failures);
  print_csv_array("redistribution_failures",
                  phase.runtime.tree.grow_redistribution_failures);
  print_csv_array("success_p50_ns", success_p50);
  print_csv_array("success_p99_ns", success_p99);
  print_csv_array("failure_p50_ns", failure_p50);
  print_csv_array("failure_p99_ns", failure_p99);
  std::cout << "\n";
}

const char* dart_node_type_name(DartNodeType type) {
  switch (type) {
    case DartNodeType::Node4: return "Node4";
    case DartNodeType::Node8: return "Node8";
    case DartNodeType::Node16: return "Node16";
    case DartNodeType::Node32: return "Node32";
    case DartNodeType::Node64: return "Node64";
    case DartNodeType::Node128: return "Node128";
    case DartNodeType::Node256: return "Node256";
    case DartNodeType::Leaf: return "Leaf";
    case DartNodeType::None: return "None";
  }
  return "Unknown";
}

uint32_t occupancy_percentile(const std::array<uint64_t, 257>& hist,
                              uint64_t count, uint64_t numerator,
                              uint64_t denominator) {
  if (count == 0) return 0;
  const uint64_t target =
      std::max<uint64_t>(1, (count * numerator + denominator - 1) /
                                denominator);
  uint64_t cumulative = 0;
  for (uint32_t value = 0; value < hist.size(); ++value) {
    cumulative += hist[value];
    if (cumulative >= target) return value;
  }
  return static_cast<uint32_t>(hist.size() - 1);
}

void print_structure_bucket(const std::string& prefix,
                            const DartStructureBucketStats& s) {
  const double occupancy = s.capacity_entries == 0
                               ? 0.0
                               : static_cast<double>(s.occupied_entries) /
                                     s.capacity_entries;
  const uint64_t occupied_slot_bytes =
      s.occupied_entries * sizeof(index_bench::dart::DartSlotData);
  const double physical_slot_amplification = occupied_slot_bytes == 0
      ? 0.0
      : static_cast<double>(s.allocated_node_bytes) / occupied_slot_bytes;
  std::cout << prefix
            << " nodes=" << s.internal_nodes
            << " capacity_entries=" << s.capacity_entries
            << " occupied_entries=" << s.occupied_entries
            << " leaf_entries=" << s.leaf_entries
            << " internal_entries=" << s.internal_entries
            << " occupancy=" << occupancy
            << " logical_node_bytes=" << s.logical_node_bytes
            << " allocated_node_bytes=" << s.allocated_node_bytes
            << " occupied_slot_bytes=" << occupied_slot_bytes
            << " physical_slot_amplification="
            << physical_slot_amplification
            << " entries_p50="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 50, 100)
            << " entries_p90="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 90, 100)
            << " entries_p99="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 99, 100)
            << " entries_max="
            << occupancy_percentile(s.occupancy_hist, s.internal_nodes, 100, 100)
            << " compressed_edge_bytes=" << s.compressed_edge_bytes;
  std::cout << " node_type_hist=";
  bool first = true;
  for (size_t type_index = 2; type_index < s.nodes_by_type.size();
       ++type_index) {
    if (s.nodes_by_type[type_index] == 0) continue;
    std::cout << (first ? "" : ",")
              << dart_node_type_name(static_cast<DartNodeType>(type_index))
              << ":" << s.nodes_by_type[type_index];
    first = false;
  }
  std::cout << " entry_count_hist=";
  first = true;
  for (size_t entries = 0; entries < s.occupancy_hist.size(); ++entries) {
    if (s.occupancy_hist[entries] == 0) continue;
    std::cout << (first ? "" : ",") << entries << ":"
              << s.occupancy_hist[entries];
    first = false;
  }
  std::cout << "\n";
}

void print_structure_stats(const DartStructureStats& stats) {
  print_structure_bucket(
      "DART structure_summary max_depth=" + std::to_string(stats.max_depth) +
          " invalid_nodes=" + std::to_string(stats.invalid_nodes) +
          " reachable_leaf_record_bytes=" +
          std::to_string(stats.reachable_leaf_record_bytes),
      stats.total);
  for (size_t type_index = 2; type_index < stats.type.size(); ++type_index) {
    const auto& bucket = stats.type[type_index];
    if (bucket.internal_nodes == 0) continue;
    print_structure_bucket(
        std::string("DART structure_type type=") +
            dart_node_type_name(static_cast<DartNodeType>(type_index)),
        bucket);
  }
  for (size_t depth = 0; depth < stats.depth.size(); ++depth) {
    const auto& bucket = stats.depth[depth];
    if (bucket.internal_nodes == 0) continue;
    print_structure_bucket(
        "DART structure_depth depth=" + std::to_string(depth), bucket);
  }
}

std::vector<uint64_t> split_preload_ops(uint64_t preload_ops,
                                        uint32_t thread_per_compute,
                                        uint32_t coro_per_thread) {
  const uint64_t total_streams =
      static_cast<uint64_t>(thread_per_compute) * coro_per_thread;
  std::vector<uint64_t> per_stream(total_streams, 0);
  if (total_streams == 0 || preload_ops == 0) return per_stream;

  const uint64_t base = preload_ops / total_streams;
  const uint64_t rem = preload_ops % total_streams;
  for (uint64_t i = 0; i < total_streams; ++i) {
    per_stream[i] = base + (i < rem ? 1 : 0);
  }
  return per_stream;
}


void print_native_stream_completions(
    const std::string& phase_name, const ReplayPhaseStats& phase) {
  std::cout << "native_stream_completion_scope index=dart phase="
            << phase_name << " timed=0 streams="
            << phase.stream_completion_ops.size() << "\n";
  for (size_t stream_id = 0;
       stream_id < phase.stream_completion_ops.size(); ++stream_id) {
    std::cout << "native_stream_completion index=dart phase=" << phase_name
              << " stream_id=" << stream_id
              << " ops=" << phase.stream_completion_ops[stream_id]
              << " status=complete\n";
  }
}

void print_native_cpu_bindings(const std::string& phase_name,
                               const DartOptions& opts,
                               const ReplayPhaseStats& phase) {
  std::cout << "native_cpu_binding_scope index=dart phase=" << phase_name
            << " timed=0 threads=" << phase.threads.size()
            << " configured=" << (opts.cpu_start >= 0 ? "true" : "false")
            << " cpu_start=" << opts.cpu_start
            << " cpu_stride=" << opts.cpu_stride << "\n";
  for (const auto& worker : phase.threads) {
    const int32_t expected_cpu =
        opts.cpu_start < 0
            ? -1
            : opts.cpu_start +
                  static_cast<int>(worker.thread_id) * opts.cpu_stride;
    std::cout << "native_cpu_binding index=dart phase=" << phase_name
              << " thread_id=" << worker.thread_id
              << " cpu_id=" << worker.cpu_id
              << " expected_cpu=" << expected_cpu
              << " worker_elapsed_s=" << worker.elapsed_s
              << " max_coro_loop_s=" << worker.max_coro_loop_s
              << " completed_ops=" << worker.stats.total_ops()
              << " status="
              << (expected_cpu < 0 ? "observed_unbound" : "bound")
              << "\n";
  }
}



void zero_root_skip_table_and_coord(DartReplayStream& driver_stream,
                                    uint64_t root_fptr,
                                    uint64_t alloc_start) {
  auto init_task = [&driver_stream, root_fptr, alloc_start]() -> task<> {
    auto& client=*driver_stream.client;
    const auto capacity=std::min<uint64_t>(client.local_buf_size(),UINT32_MAX);
    if (capacity<sizeof(index_bench::dart::DartInternalHeader))
      throw std::runtime_error("DART initialization buffer too small");
    for (uint64_t offset=0;offset<alloc_start;) {
      const auto count=static_cast<uint32_t>(std::min(capacity,alloc_start-offset));
      std::memset(client.local_buf(),0,count);
      if (offset==0)
        reinterpret_cast<index_bench::dart::DartInternalHeader*>(client.local_buf())->set_live();
      co_await client.rdma_ctx()->write(root_fptr+offset,client.local_buf(),count);
      offset+=count;
    }
  };
  driver_stream.client->rdma_ctx()->client()->run(init_task());
}

void rebuild_skip_table(DartReplayStream& driver_stream) {
  auto rebuild_task = [&driver_stream]() -> task<> {
    co_await driver_stream.tree->rebuild_skip_table(*driver_stream.client);
  };
  driver_stream.client->rdma_ctx()->client()->run(rebuild_task());
}


task<> run_smoke_stream(DartReplayStream* stream, uint32_t thread_id,
                        uint32_t coro_id, uint32_t count) {
  // A stream is identified by (thread, coroutine).  Reusing only coro_id made
  // different worker threads update and scan the same smoke keys while each
  // thread still expected a private key set, producing false failures.
  const std::string prefix = std::to_string(thread_id) + "_" +
                             std::to_string(coro_id) + "_smoke_";

  for (uint32_t i = 0; i < count; ++i) {
    std::string k = prefix + std::to_string(i);
    std::string v = "value_" + std::to_string(coro_id) + "_" +
                    std::to_string(i);
    co_await stream->index->put(ByteKey(k.data(), k.size()),
                                ByteValue(v.data(), v.size()));
  }

  for (uint32_t i = 0; i < count; ++i) {
    std::string k = prefix + std::to_string(i);
    std::string expected = "value_" + std::to_string(coro_id) + "_" +
                           std::to_string(i);
    auto got = co_await stream->index->get(ByteKey(k.data(), k.size()));
    if (!got.has_value() || got->value().to_string() != expected) {
      throw std::runtime_error("smoke get mismatch for key=" + k);
    }
  }

  auto scan_result =
      co_await stream->index->scan(ByteKey(prefix.data(), prefix.size()), count);
  if (scan_result.size() != count) {
    throw std::runtime_error("smoke scan size mismatch");
  }
  for (size_t i = 1; i < scan_result.size(); ++i) {
    if (scan_result[i - 1].key().to_string() >
        scan_result[i].key().to_string()) {
      throw std::runtime_error("smoke scan order mismatch");
    }
  }

  std::string update_key = prefix + std::to_string(count / 2);
  co_await stream->index->put(ByteKey(update_key.data(), update_key.size()),
                              ByteValue("updated", 7));
  auto updated = co_await stream->index->get(
      ByteKey(update_key.data(), update_key.size()));
  if (!updated.has_value() || updated->value().to_string() != "updated") {
    throw std::runtime_error("smoke update mismatch");
  }

  // Grow the same record well beyond its original allocation.  DART must
  // publish an out-of-place leaf through the parent slot; an in-place rewrite
  // would corrupt the following remote allocation.
  std::string long_value(512,
                         static_cast<char>('a' + (coro_id % 26)));
  const std::string stamp = "grown_" + std::to_string(coro_id) + "_" +
                            std::to_string(count / 2);
  std::copy(stamp.begin(), stamp.end(), long_value.begin());
  co_await stream->index->put(ByteKey(update_key.data(), update_key.size()),
                              ByteValue(long_value.data(), long_value.size()));
  auto grown = co_await stream->index->get(
      ByteKey(update_key.data(), update_key.size()));
  if (!grown.has_value() || grown->value().to_string() != long_value) {
    throw std::runtime_error("smoke growing update mismatch");
  }

  auto expect_value = [&](const std::string& k,
                          const std::string& expected) -> task<> {
    auto got = co_await stream->index->get(ByteKey(k.data(), k.size()));
    if (!got.has_value() || got->value().to_string() != expected) {
      throw std::runtime_error("smoke binary/prefix get mismatch");
    }
  };

  std::string binary_base = prefix + "binary_prefix";
  std::string binary_short = binary_base;
  std::string binary_nul = binary_base;
  binary_nul.push_back('\0');
  binary_nul.push_back('x');
  std::string binary_one = binary_base;
  binary_one.push_back('\1');
  binary_one.push_back('x');

  co_await stream->index->put(ByteKey(binary_short.data(), binary_short.size()),
                              ByteValue("short", 5));
  co_await stream->index->put(ByteKey(binary_nul.data(), binary_nul.size()),
                              ByteValue("nul", 3));
  co_await stream->index->put(ByteKey(binary_one.data(), binary_one.size()),
                              ByteValue("one", 3));
  co_await expect_value(binary_short, "short");
  co_await expect_value(binary_nul, "nul");
  co_await expect_value(binary_one, "one");

  // A count-based scan must walk to the next existing keys.  The old YCSB-only
  // implementation treated start+count as a numeric end key, which returned
  // an empty result for this sparse range.
  const std::string sparse_prefix = prefix + "zz_sparse_";
  const std::string sparse_010 = sparse_prefix + "010";
  const std::string sparse_020 = sparse_prefix + "020";
  const std::string sparse_start = sparse_prefix + "005";
  co_await stream->index->put(ByteKey(sparse_010.data(), sparse_010.size()),
                              ByteValue("s10", 3));
  co_await stream->index->put(ByteKey(sparse_020.data(), sparse_020.size()),
                              ByteValue("s20", 3));
  auto sparse_scan = co_await stream->index->scan(
      ByteKey(sparse_start.data(), sparse_start.size()), 2);
  if (sparse_scan.size() != 2 ||
      sparse_scan[0].key().to_string() != sparse_010 ||
      sparse_scan[1].key().to_string() != sparse_020) {
    throw std::runtime_error("smoke sparse scan mismatch");
  }
}

void run_smoke(
    const DartOptions& opts, std::vector<DartReplayStream>& streams,
    const DartWorkerFailureContext* failure_context = nullptr) {
  std::vector<std::thread> workers;
  workers.reserve(opts.thread_per_compute);
  std::vector<std::exception_ptr> worker_errors(opts.thread_per_compute);

  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    workers.emplace_back([&, t]() {
      try {
        if (opts.cpu_start >= 0) {
          bind_core(opts.cpu_start + static_cast<int>(t) * opts.cpu_stride);
        }
        std::vector<task<>> tasks;
        tasks.reserve(opts.coro_per_thread);

        const uint32_t total_keys = opts.smoke_keys;
        const uint32_t coros = opts.coro_per_thread;
        const uint32_t base_keys = total_keys / coros;
        const uint32_t remainder = total_keys % coros;

        for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
          auto& stream =
              streams[parse_stream_index(t, c, opts.coro_per_thread)];
          const uint32_t count = base_keys + (c < remainder ? 1 : 0);
          tasks.emplace_back(run_smoke_stream(&stream, t, c, count));
        }

        auto* driver_client =
            streams[parse_stream_index(t, 0, opts.coro_per_thread)].client;
        auto results =
            driver_client->rdma_ctx()->client()->run(gather(std::move(tasks)));
        for (auto& result : results) {
          result.result();
        }
      } catch (...) {
        worker_errors[t] = std::current_exception();
        auto& failure_stream =
            streams[parse_stream_index(t, 0, opts.coro_per_thread)];
        report_worker_failure(failure_stream, failure_context);
      }
    });
  }

  for (auto& th : workers) th.join();
  for (const auto& error : worker_errors) {
    if (error) {
      std::rethrow_exception(error);
    }
  }
  std::cout << "[DartClient] smoke test ALL PASS." << std::endl;
}

void run_client(DartOptions opts) {
  uint64_t full_load_records=0;
  std::vector<five_index_window::Segment> scan_windows;
  if (!opts.scan_window_endpoints.empty()) {
    if (!opts.preload_trace || opts.num_comp_node != 1 || opts.run_trace_roots.size()!=1)
      throw std::runtime_error("DART windows require preloaded single-CN single input root");
    const auto text=opts.scan_window_endpoints;
    const auto total=std::stoull(text.substr(text.rfind(',')+1));
    const auto plan=five_index_window::parse(text,total,opts.thread_per_compute*opts.coro_per_thread);
    scan_windows.assign(plan.begin(),plan.end());
    const auto root=opts.run_trace_roots.front();opts.run_trace_roots.assign(3,root);
  }
  const char* suffix_trial = std::getenv("DMINDEX_DART_SCAN_SUFFIX_AB");
  const bool scan_suffix_ab = suffix_trial && std::string_view(suffix_trial) == "1";
  if (scan_suffix_ab) {
    if (!opts.independent_query_verify || opts.run_trace_roots.size() != 1 ||
        !scan_windows.empty() || !opts.index_cache_prefix_only)
      throw std::runtime_error("DART scan-start A/B requires one independently verified Prefix Scan trace");
    const auto root = opts.run_trace_roots.front();
    opts.run_trace_roots.push_back(root);
  }
  if (opts.cold_query_cache &&
      (!opts.independent_query_verify || scan_suffix_ab || !scan_windows.empty()))
    throw std::runtime_error("DART cold Scan requires independent replay and separate trace roots");
  const auto timed_query_phases=opts.run_trace_roots.size();
  if (opts.independent_query_verify) {
    if (!opts.preload_trace || !opts.load_enabled || !opts.verify_load_search ||
        (opts.num_comp_node!=1 && !opts.exact_scan_global_records) || opts.preload_ops || timed_query_phases==0 || timed_query_phases>3)
      throw std::runtime_error("DART independent queries require full fresh Load and bounded phases");
    const auto roots=opts.run_trace_roots;
    if (opts.cold_query_cache) {
      opts.run_trace_roots.clear();
      for (const auto& root : roots) {
        opts.run_trace_roots.push_back(root);
        opts.run_trace_roots.push_back(root);
      }
    } else {
      opts.run_trace_roots.insert(opts.run_trace_roots.end(),roots.begin(),roots.end());
    }
    const auto windows=scan_windows;
    scan_windows.insert(scan_windows.end(),windows.begin(),windows.end());
  }
  // DartRdmaCluster allocates and registers the client MR in this thread.
  // Bind before first touch so it shares a NUMA node with replay workers.
  if (opts.cpu_start >= 0) {
    bind_core(opts.cpu_start);
  }
  std::vector<std::string> memory_hosts = opts.memory_hosts;
  if (memory_hosts.empty()) memory_hosts.push_back(opts.host);
  std::vector<int> memory_ports = opts.memory_ports;
  if (memory_ports.empty()) memory_ports.push_back(opts.port);
  if (memory_ports.size() == 1 && memory_hosts.size() > 1) {
    memory_ports.resize(memory_hosts.size(), memory_ports.front());
  }
  if (memory_hosts.size() != memory_ports.size()) {
    throw std::invalid_argument(
        "DART memory host/port list lengths do not match");
  }
  if (opts.num_mem_machine != memory_hosts.size()) {
    throw std::invalid_argument(
        "--num_mem_machine must match --memory_hosts");
  }
  std::cout << "[DartClient] Connecting to " << memory_hosts.size()
            << " MN(s)";
  for (size_t i = 0; i < memory_hosts.size(); ++i) {
    std::cout << (i == 0 ? " " : ",") << memory_hosts[i] << ":"
              << memory_ports[i];
  }
  std::cout << std::endl;

  const bool use_trace =
      (opts.load_enabled && !opts.load_trace_root.empty()) ||
      (opts.run_enabled && !opts.run_trace_roots.empty());

  if (opts.load_enabled && !opts.load_trace_root.empty()) {
    require_trace_root(opts.load_trace_root, "load");
    validate_trace_files_no_delete(opts, opts.load_trace_root, "load");
  }
  for (const auto& run_trace_root : opts.run_trace_roots) {
    require_trace_root(run_trace_root, "run");
    validate_trace_files_no_delete(opts, run_trace_root, "run");
  }
  if (opts.preload_ops > 0 && opts.load_trace_root.empty()) {
    throw std::invalid_argument("--preload_ops requires --load_trace_root");
  }

  DartRdmaCluster cluster(dmindex::runtime::replay_device("mlx5_0"), opts.ib_port, opts.gid_idx,
                          opts.thread_per_compute, opts.coro_per_thread,
                          opts.num_comp_node, opts.machine_id,
                          memory_hosts, memory_ports,
                          opts.mr_id, opts.tempmp_size, opts.buf_per_coro_mb,
                          opts.max_coro, opts.cq_size);

  const uint64_t root_fptr = encode_fptr(0, 0);
  constexpr uint32_t kSkipTableBuckets = 256;
  constexpr uint32_t kSkipTableSlotSize = 16;
  const uint64_t skip_table_fptr =
      encode_fptr(0, type_to_size(DartNodeType::Node256));
  const uint64_t coord_region_fptr =
      type_to_size(DartNodeType::Node256) +
      static_cast<uint64_t>(kSkipTableBuckets) *
          DartSkipTable::kSlotsPerBucket * kSkipTableSlotSize;
  const DartCoordLayout coord_layout{
      encode_fptr(0, coord_region_fptr),
      encode_fptr(0, coord_region_fptr + sizeof(uint64_t)),
      encode_fptr(0, coord_region_fptr + 2 * sizeof(uint64_t)),
      encode_fptr(0, coord_region_fptr + kCoordHeaderWords *
                                            sizeof(uint64_t)),
      align_up_64(coord_region_fptr + kCoordRegionBytes),
  };
  const auto official_e_spec = dmindex::replay::official_e::configured();
  if (official_e_spec.enabled()) {
    dmindex::replay::official_e::require(
        opts.load_enabled && opts.verify_load_search && opts.preload_trace &&
        opts.run_trace_roots.size()==1 && !opts.independent_query_verify &&
        static_cast<ycsb_trace::KeyMode>(opts.key_mode)==ycsb_trace::KeyMode::OfficialYcsbString &&
        opts.fixed_key_size==0 && opts.fixed_value_len==official_e_spec.value_bytes,
        "Official E needs native variable keys, verified Load and a single full mixed input");
  }
  const uint64_t alloc_start = coord_layout.alloc_start +
      (official_e_spec.enabled() && !official_e_spec.fixed_keys
           ? align_up_64(dmindex::replay::official_e::state_bytes) : 0);
  const uint64_t run_epoch = opts.run_epoch == 0 ? 1 : opts.run_epoch;

  std::vector<DartReplayStream> streams;
  streams.reserve(static_cast<size_t>(opts.thread_per_compute) *
                  opts.coro_per_thread);
  auto index_cache = std::make_unique<DartIndexCache>(
      opts.index_cache_bytes, opts.index_cache_exact_only,
      opts.index_cache_prefix_only, opts.index_cache_radix);
  std::unique_ptr<index_bench::dart::DartLocalKeyLockTable> local_key_locks;
  if (opts.local_key_lock_slots != 0) {
    local_key_locks =
        std::make_unique<index_bench::dart::DartLocalKeyLockTable>(
            opts.local_key_lock_slots);
  }
  std::cout << "[DartClient] Local coordination="
            << (opts.local_key_lock_slots == 0
                    ? "off"
                    : "exact_update_write_group")
            << " slots=" << opts.local_key_lock_slots << std::endl;
  const uint64_t stream_count =
      static_cast<uint64_t>(opts.thread_per_compute) * opts.coro_per_thread;
  const uint64_t express_cache_bytes_per_stream =
      stream_count == 0 ? 0 : opts.express_meta_cache_bytes / stream_count;
  const uint64_t alloc_end = std::numeric_limits<uint64_t>::max();
  const DartNodeType initial_node_type =
      index_bench::dart::dart_node_type_for_slot_count(
          opts.initial_node_slots);
  std::cout << "[DartClient] Initial branch node slots="
            << opts.initial_node_slots << std::endl;
  std::cout << "[DartClient] Grow protocol="
            << (opts.grow_entry_freeze ? "entry_freeze" : "locked")
            << std::endl;
  std::cout << "[DartClient] Slot mutation protocol="
            << (opts.slot_mutation_cas ? "cas" : "locked") << std::endl;
  const char* concurrency_protocol =
      !opts.grow_entry_freeze
          ? "reread_locked"
          : (opts.slot_mutation_cas
                 ? "entry_freeze"
                 : "hybrid_entry_freeze_locked_mutation");
  std::cout << "[DartClient] Concurrency protocol="
            << concurrency_protocol << std::endl;
  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
      DartClient* client = cluster.dart_client(t, c);
      if (!client) {
        throw std::runtime_error("missing DartClient for stream");
      }
      client->set_max_doorbell_reads(
          std::max<uint32_t>(1, 60 / opts.coro_per_thread));
      DartReplayStream stream;
      stream.thread_id = t;
      stream.coro_id = c;
      stream.client = client;
      stream.tree = std::make_unique<DartTree>(
          client->rdma_ctx(), root_fptr, alloc_start, alloc_end,
          opts.hash_bucket_size, initial_node_type);
      stream.skip_table = std::make_unique<DartSkipTable>(
          client->rdma_ctx(), skip_table_fptr, kSkipTableBuckets);
      stream.skip_table->set_doorbell_lookup(opts.skip_table_doorbell);
      stream.skip_table->set_hot_cache_capacity_bytes(
          express_cache_bytes_per_stream);
      stream.tree->set_index_cache(index_cache.get());
      stream.tree->set_cache_latency_stats(opts.cache_latency_stats);
      stream.tree->set_grow_latency_stats(opts.grow_latency_stats);
      stream.tree->set_grow_entry_freeze(opts.grow_entry_freeze);
      stream.tree->set_slot_mutation_cas(opts.slot_mutation_cas);
      stream.tree->set_skip_table(stream.skip_table.get());
      stream.index =
          std::make_unique<DartIndex>(stream.tree.get(), client,
                                      local_key_locks.get());
      streams.emplace_back(std::move(stream));
    }
  }

  auto& driver_stream = streams.front();
  DartFailureGuard failure_guard(driver_stream, coord_layout, run_epoch,
                                 opts.machine_id);
  if (opts.machine_id == 0) {
    zero_root_skip_table_and_coord(driver_stream, root_fptr, alloc_start);
    write_u64(driver_stream, coord_layout.ready_epoch_fptr, run_epoch);
  } else {
    wait_for_epoch(driver_stream, coord_layout, run_epoch,
                   opts.coord_timeout_seconds);
  }
  failure_guard.arm();
  arrive_and_wait(driver_stream, coord_layout, DartBarrierSlot::InitReady,
                  opts.num_comp_node, run_epoch, opts.coord_timeout_seconds,
                  DartCoordStage::Initialize);
  // Paper-style DART maintains and consults EST while the tree grows.  Start
  // both policies before preload/load instead of rebuilding only after load.
  configure_skip_table_policy(streams, opts.skip_table_lookup,
                              opts.skip_table_maintenance, opts);
  std::cout << "[DartClient] EST load policy lookup="
            << opts.skip_table_lookup
            << " maintenance=" << opts.skip_table_maintenance << std::endl;

  const bool skip_table_active =
      opts.skip_table_lookup || opts.skip_table_maintenance;
  const uint64_t effective_preload_ops =
      skip_table_active ? opts.preload_ops : 0;
  if (opts.machine_id == 0 && opts.preload_ops > 0 && !skip_table_active) {
    std::cout
        << "[DartClient] Skip-table disabled; ignoring preload and running load "
           "directly."
        << std::endl;
  }

  if (!use_trace) {
    failure_guard.set_stage(DartCoordStage::Smoke);
    const DartWorkerFailureContext failure_context{
        &coord_layout, run_epoch, opts.machine_id, DartCoordStage::Smoke};
    run_smoke(opts, streams, &failure_context);
    std::cout << "[DartClient] Done." << std::endl;
    return;
  }

  const std::vector<uint64_t> preload_ops_per_stream =
      split_preload_ops(effective_preload_ops, opts.thread_per_compute,
                        opts.coro_per_thread);
  std::vector<uint64_t> zero_skip(static_cast<size_t>(opts.thread_per_compute) *
                                      opts.coro_per_thread,
                                  0);
  std::vector<uint64_t> zero_max = zero_skip;
  const uint64_t load_max_ops =
      opts.load_max_ops != 0 ? opts.load_max_ops : opts.max_ops;
  const uint64_t run_max_ops =
      opts.run_max_ops != 0 ? opts.run_max_ops : opts.max_ops;
  std::vector<uint64_t> load_replay_max(zero_skip.size(), load_max_ops);
  std::vector<uint64_t> run_replay_max(zero_skip.size(), run_max_ops);

  if (effective_preload_ops > 0) {
    failure_guard.set_stage(DartCoordStage::Preload);
    if (opts.machine_id == 0) {
      const DartWorkerFailureContext failure_context{
          &coord_layout, run_epoch, opts.machine_id, DartCoordStage::Preload};
      ReplayPhaseStats preload = run_trace_phase(
          "preload", opts, opts.load_trace_root, streams, zero_skip,
          preload_ops_per_stream, &failure_context);
      print_native_stream_completions("preload", preload);
      print_native_cpu_bindings("preload", opts, preload);
      print_phase_stats("preload", opts.machine_id, preload,
                        index_cache.get(), &streams);

    }
    arrive_and_wait(driver_stream, coord_layout, DartBarrierSlot::PreloadDone,
                    opts.num_comp_node, run_epoch,
                    opts.coord_timeout_seconds, DartCoordStage::Preload);
    if (opts.machine_id != 0) {
      configure_skip_table_policy(streams, opts.skip_table_lookup,
                                  opts.skip_table_maintenance, opts);
    }
    arrive_and_wait(driver_stream, coord_layout,
                    DartBarrierSlot::PreloadRebuildDone,
                    opts.num_comp_node, run_epoch,
                    opts.coord_timeout_seconds, DartCoordStage::Preload);
  }

  if (opts.load_enabled && !opts.load_trace_root.empty()) {
    failure_guard.set_stage(DartCoordStage::Load);
    arrive_and_wait(driver_stream, coord_layout, DartBarrierSlot::LoadStart,
                    opts.num_comp_node, run_epoch,
                    opts.coord_timeout_seconds, DartCoordStage::Load);
    const DartWorkerFailureContext load_failure_context{
        &coord_layout, run_epoch, opts.machine_id, DartCoordStage::Load};
    ReplayPhaseStats load = run_trace_phase(
        "load", opts, opts.load_trace_root, streams, preload_ops_per_stream,
        load_replay_max, &load_failure_context);
    full_load_records=load.total.insert_ops;
    print_native_stream_completions("load", load);
    print_native_cpu_bindings("load", opts, load);
    print_phase_stats("load", opts.machine_id, load, index_cache.get(),
                      &streams);
    arrive_and_wait(driver_stream, coord_layout, DartBarrierSlot::LoadDone,
                    opts.num_comp_node, run_epoch,
                    opts.coord_timeout_seconds, DartCoordStage::Load);
    bool verify_failed = false;
    if (opts.verify_load_search) {
      failure_guard.set_stage(DartCoordStage::Verify);
      const DartWorkerFailureContext verify_failure_context{
          &coord_layout, run_epoch, opts.machine_id, DartCoordStage::Verify};
      VerifyPhaseStats verify = verify_load_phase(
          opts, opts.load_trace_root, streams, preload_ops_per_stream,
          load_replay_max, &verify_failure_context);
      std::cout << "[DartClient] verify-load checked="
                << verify.total.checked_keys
                << " missing=" << verify.total.missing_keys
                << " mismatched=" << verify.total.value_mismatches
                << " elapsed_s=" << verify.elapsed_s
                << " iops="
                << (static_cast<double>(verify.total.checked_keys) /
                    std::max(verify.elapsed_s, 1e-9))
                << " index_cache_probes="
                << verify.runtime.tree.index_cache_probes
                << " index_cache_hits="
                << verify.runtime.tree.index_cache_hits
                << " index_cache_leaf_hits="
                << verify.runtime.tree.index_cache_leaf_hits
                << " index_cache_misses="
                << verify.runtime.tree.index_cache_misses
                << " index_cache_stale="
                << verify.runtime.tree.index_cache_stale
                << " start_index_cache="
                << verify.runtime.tree.start_from_index_cache
                << " start_skip_table="
                << verify.runtime.tree.start_from_skip_table
                << " start_root=" << verify.runtime.tree.start_from_root
                << " fallback_root=" << verify.runtime.tree.fallback_to_root
                << " rdma_reads=" << verify.runtime.rdma.read_ops
                << " doorbell_read_batches="
                << verify.runtime.rdma.doorbell_read_batches
                << " doorbell_read_ops="
                << verify.runtime.rdma.doorbell_read_ops
                << " internal_reads="
                << verify.runtime.rdma.internal_read_ops
                << " leaf_record_reads="
                << verify.runtime.rdma.leaf_record_read_ops
                << " parent_slot_reads="
                << verify.runtime.rdma.parent_slot_read_ops
                << std::endl;
      verify_failed = verify.total.missing_keys != 0 ||
                      verify.total.value_mismatches != 0;
    }
    arrive_and_wait(driver_stream, coord_layout, DartBarrierSlot::VerifyDone,
                    opts.num_comp_node, run_epoch,
                    opts.coord_timeout_seconds, DartCoordStage::Verify);
    if (verify_failed) {
      throw std::runtime_error("DART load verification failed");
    }
    if (opts.run_enabled && !opts.run_trace_roots.empty()) {
      configure_skip_table_policy(streams, opts.skip_table_lookup,
                                  opts.skip_table_maintenance, opts);
      arrive_and_wait(driver_stream, coord_layout,
                      DartBarrierSlot::RunRebuildDone, opts.num_comp_node,
                      run_epoch, opts.coord_timeout_seconds,
                      DartCoordStage::Run);
    }
  }

  if (opts.run_enabled) {
    if (opts.clear_local_caches_before_run) {
      index_cache->clear();
      for (auto& stream : streams) {
        stream.skip_table->clear_local_cache();
      }
      std::cout << "dart_cold_query_cache_reset index_cache_entries="
                << index_cache->valid_entries()
                << " index_cache_used_bytes=" << index_cache->used_bytes()
                << " skip_table_local_caches=cleared\n";
    }
    failure_guard.set_stage(DartCoordStage::Run);
    const bool reset_each_window = scan_suffix_ab || (std::getenv("DMINDEX_RESET_CACHE_PER_WINDOW") && std::string_view(std::getenv("DMINDEX_RESET_CACHE_PER_WINDOW"))=="1");
    for (size_t run_idx = 0; run_idx < opts.run_trace_roots.size(); ++run_idx) {
      if (opts.independent_query_verify) {
        opts.query_verification = opts.cold_query_cache
            ? run_idx % 2 != 0 : run_idx >= timed_query_phases;
        opts.check_reads=opts.query_verification;opts.check_scans=opts.query_verification;
        opts.exact_scan_records=opts.query_verification ? (opts.exact_scan_global_records ? opts.exact_scan_global_records : full_load_records) : 0;
        if (opts.cold_query_cache && !opts.query_verification) {
          index_cache->clear();
          for (auto& stream : streams) stream.skip_table->clear_local_cache();
          if (index_cache->valid_entries() || index_cache->used_bytes())
            throw std::runtime_error("DART cold cache reset failed");
          std::cout << "query_cache_prepare next_phase=run-"
                    << std::filesystem::path(opts.run_trace_roots[run_idx]).filename().string()
                    << " timed=0 policy=cold resident=0\n";
        } else if (!opts.cold_query_cache &&
                   (reset_each_window || run_idx==0 || run_idx==timed_query_phases)) {
          index_cache->clear();
          for (auto &stream:streams) stream.skip_table->clear_local_cache();
          const DartWorkerFailureContext warm_failure{&coord_layout,run_epoch,opts.machine_id,DartCoordStage::Verify};
          const auto checked=verify_load_phase(opts,opts.load_trace_root,streams,zero_skip,
                                              load_replay_max,&warm_failure);
          if (checked.total.checked_keys!=full_load_records || checked.total.missing_keys || checked.total.value_mismatches)
            throw std::runtime_error("DART query preparation full Load verification failed");
          std::cout << "query_cache_prepare next_phase=" << (opts.query_verification ? "run_verify" : "run")
                    << " timed=0 policy=clear-content-then-full-load-verify verified="
                    << checked.total.checked_keys << "\n";
        }
      }
      const auto& run_trace_root = opts.run_trace_roots[run_idx];
      const auto run_start_slot = static_cast<DartBarrierSlot>(
          static_cast<uint32_t>(DartBarrierSlot::RunBarrierBase) +
          static_cast<uint32_t>(run_idx * 2));
      const auto run_done_slot = static_cast<DartBarrierSlot>(
          static_cast<uint32_t>(DartBarrierSlot::RunBarrierBase) +
          static_cast<uint32_t>(run_idx * 2 + 1));
      arrive_and_wait(driver_stream, coord_layout, run_start_slot,
                      opts.num_comp_node, run_epoch,
                      opts.coord_timeout_seconds, DartCoordStage::Run);
      std::string label = std::filesystem::path(run_trace_root).filename().string();
      if (label.empty()) label = run_trace_root;
      const uint32_t suffix_bytes = run_idx % timed_query_phases == 0 ? 3 : 0;
      if (scan_suffix_ab) {
        label = "trim" + std::to_string(suffix_bytes) + "-" + label;
        for (auto& stream : streams)
          stream.tree->configure_scan_start_trial(suffix_bytes, !opts.query_verification);
      }
      if (opts.query_verification) label="verify-"+label;
      const DartWorkerFailureContext run_failure_context{
          &coord_layout, run_epoch, opts.machine_id, DartCoordStage::Run};
      auto query_skip=zero_skip;
      auto query_max=run_replay_max;
      if (!scan_windows.empty()) {
        const auto window=scan_windows.at(run_idx);
        for (size_t source=0;source<query_skip.size();++source) {
          const auto span=five_index_window::local(window,source,query_skip.size());
          query_skip[source]=span.begin;query_max[source]=span.end-span.begin;
        }
        std::cout << "scan_window_boundary phase=run-" << label
                  << " global_begin=" << window.begin << " global_end=" << window.end
                  << " cache_preserved_between_segments=" << (reset_each_window ? 0 : 1) << " boundary=worker-join-relaunch\n";
      }
      dmindex::replay::official_e::DwtreeRun e_run;
      if (official_e_spec.enabled()) {
        e_run.spec=official_e_spec;
        e_run.base=encode_fptr(0,coord_layout.alloc_start);
        e_run.oracle=dmindex::replay::official_e::build_oracle(official_e_spec);
        index_cache->clear();
        for (auto &stream:streams)
          stream.skip_table->clear_local_cache();
      }
      ReplayPhaseStats run = run_trace_phase(
          "run-" + label, opts, run_trace_root, streams, query_skip,
          query_max, &run_failure_context,official_e_spec.enabled()?&e_run:nullptr);
      if (!scan_windows.empty()) {
        const auto window=scan_windows.at(run_idx);
        if (run.total.total_ops()!=window.end-window.begin)
          throw std::runtime_error("DART window actual operation count mismatch");
      }
      if (scan_suffix_ab && !opts.query_verification) {
        std::array<std::array<uint64_t, 7>, 2> widths{};
        for (const auto& stream : streams)
          for (size_t path = 0; path < widths.size(); ++path)
            for (size_t i = 0; i < widths[path].size(); ++i)
              widths[path][i] += stream.tree->scan_slot_widths()[path][i];
        std::cout << "dart_scan_suffix_window phase=run-" << label << " trim=" << suffix_bytes
                  << " ops=" << run.total.total_ops();
        for (size_t i = 0; i < widths[0].size(); ++i)
          std::cout << " start" << (4u << i) << "=" << widths[1][i]
                    << " down" << (4u << i) << "=" << widths[0][i];
        std::cout << "\n";
      }
      print_native_stream_completions("run-" + label, run);
      print_native_cpu_bindings("run-" + label, opts, run);
      print_phase_stats("run-" + label, opts.machine_id, run,
                        index_cache.get(), &streams);
      if (opts.check_reads &&
          (run.total.missing_reads != 0 ||
           run.total.mismatched_reads != 0)) {
        throw std::runtime_error("DART run read verification failed");
      }
      if (opts.check_scans &&
          (run.total.scan_order_violations != 0 ||
           run.total.scan_lower_bound_violations != 0 ||
           run.total.scan_key_decode_failures != 0 ||
           run.total.scan_value_mismatches != 0)) {
        throw std::runtime_error("DART run scan verification failed");
      }
      arrive_and_wait(driver_stream, coord_layout, run_done_slot,
                      opts.num_comp_node, run_epoch,
                      opts.coord_timeout_seconds, DartCoordStage::Run);
      if (official_e_spec.enabled()) {
        e_run.final_verify=true;
        const auto final=run_trace_phase(
            "e_verify_final",opts,run_trace_root,streams,query_skip,query_max,
            &run_failure_context,&e_run);
        print_phase_stats("e_verify_final",opts.machine_id,final,index_cache.get(),&streams);
        std::cout<<"official_e_complete index=dart cn="<<opts.machine_id
                 <<" load="<<full_load_records<<" scans="<<run.total.scan_ops
                 <<" inserts="<<run.total.insert_ops<<" returned="<<run.total.scanned_records
                 <<" gets="<<run.total.read_ops<<" updates="<<run.total.update_ops
                 <<" final_checked="<<final.total.read_ops
                 <<" exact_scan_oracle="<<official_e_spec.exact_scan_oracle()
                 <<" status=PASS\n";
      }
    }
  }

  const DartRuntimeStats lifetime_runtime = collect_runtime_stats(streams);
  const char* cache_mode =
      !index_cache || index_cache->capacity_bytes() == 0
          ? "off"
          : (index_cache->radix_mode() ? "radix" : "direct");
  std::cout << "dart_cache_summary mode=" << cache_mode
            << " logical_budget_bytes="
            << (index_cache ? index_cache->capacity_bytes() : 0)
            << " used_bytes="
            << (index_cache ? index_cache->used_bytes() : 0)
            << " allocated_bytes="
            << (index_cache ? index_cache->allocated_bytes() : 0)
            << " valid_entries="
            << (index_cache ? index_cache->valid_entries() : 0)
            << " cached_payload="
            << (index_cache && index_cache->capacity_bytes() != 0
                    ? "child_slot_hint"
                    : "none")
            << "\n";
  for (size_t mem_id = 0; mem_id < opts.memory_hosts.size(); ++mem_id) {
    std::cout << "native_mn_resource index=dart"
              << " scope=lifetime_including_init_load_verify_run"
              << " mem_id=" << mem_id
              << " alloc_ops="
              << lifetime_runtime.rdma.remote_alloc_ops_by_mem[mem_id]
              << " alloc_bytes="
              << lifetime_runtime.rdma.remote_alloc_aligned_bytes_by_mem[mem_id]
              << " read_ops="
              << lifetime_runtime.rdma.read_ops_by_mem[mem_id]
              << " read_bytes="
              << lifetime_runtime.rdma.read_bytes_by_mem[mem_id]
              << " write_ops="
              << lifetime_runtime.rdma.write_ops_by_mem[mem_id]
              << " write_bytes="
              << lifetime_runtime.rdma.write_bytes_by_mem[mem_id] << "\n";
  }

  if (opts.structure_stats && opts.machine_id == 0) {
    failure_guard.set_stage(DartCoordStage::Audit);
    DartStructureStats structure =
        driver_stream.client->rdma_ctx()->client()->run(
            driver_stream.tree->audit_structure(*driver_stream.client));
    print_structure_stats(structure);

    // The root Node256 is initialized in-place and therefore does not pass
    // through the per-coroutine allocator. Add it back when comparing all
    // allocated internal bytes with the quiescent reachable tree.
    if (opts.num_comp_node == 1) {
      const DartRuntimeStats runtime = collect_runtime_stats(streams);
      const uint64_t allocated_internal_bytes =
          runtime.rdma.internal_alloc_aligned_bytes +
          dart_allocated_node_size(DartNodeType::Node256);
      const uint64_t orphan_internal_bytes =
          allocated_internal_bytes > structure.total.allocated_node_bytes
              ? allocated_internal_bytes - structure.total.allocated_node_bytes
              : 0;
      const uint64_t obsolete_leaf_record_bytes =
          runtime.rdma.leaf_alloc_aligned_bytes >
                  structure.reachable_leaf_record_bytes
              ? runtime.rdma.leaf_alloc_aligned_bytes -
                    structure.reachable_leaf_record_bytes
              : 0;
      std::cout << "DART space_summary scope=1cn"
                << " allocated_internal_bytes=" << allocated_internal_bytes
                << " reachable_internal_bytes="
                << structure.total.allocated_node_bytes
                << " orphan_internal_bytes=" << orphan_internal_bytes
                << " allocated_leaf_record_bytes="
                << runtime.rdma.leaf_alloc_aligned_bytes
                << " reachable_leaf_record_bytes="
                << structure.reachable_leaf_record_bytes
                << " obsolete_leaf_record_bytes="
                << obsolete_leaf_record_bytes << "\n";
    }
  }

  std::cout << "[DartClient] Done." << std::endl;
}

} // namespace

int dmindex::drivers::dart_trace_main(int argc, char** argv) {
  try {
    DartOptions opts = DartOptions::parse(argc, argv);
    if (opts.show_help) {
      std::cout
          << "usage:\n"
          << "  test_dart --role server [--port N --gid_idx N --mr_id N "
             "--mem_gb N]\n"
          << "  test_dart --role client --memory_hosts host[,host] "
             "--load_trace_root PATH\n"
          << "    [--memory_ports p[,p] --threads N --coro N]\n"
          << "    [--num_comp N --machine_id N --run_epoch N]\n"
          << "    [--key_mode MODE --key_size N --value_size N]\n"
          << "    [--load_max_ops N --run_trace_root PATH "
             "--run_max_ops N]\n"
          << "    [--verify_load_search --check_reads --check_scans]\n"
          << "    [--initial_node_slots N --grow_protocol "
             "entry_freeze|locked]\n"
          << "    [--slot_mutation_protocol cas|locked]\n"
          << "    [--index_cache_bytes N --index_cache_radix 0|1]\n"
          << "    [--clear_local_caches_before_run]\n"
          << "    [--index_cache_exact_only 0|1 "
             "--index_cache_prefix_only 0|1]\n"
          << "    [--cache_latency_stats --local_key_lock_slots N]\n";
      return 0;
    }

    if (opts.role == "server") {
      run_server(opts);
    } else if (opts.role == "client") {
      run_client(opts);
    } else {
      std::cerr << "Unknown role: " << opts.role << std::endl;
      return 1;
    }
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "test_dart error: " << e.what() << std::endl;
    return 1;
  }
}
