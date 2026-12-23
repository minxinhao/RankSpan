#include "dmindex/replay/wall_perf.h"
#pragma once

#include "chime/chime_rdma_allocator.h"
#include "chime/chime_rdma_cache.h"
#include "chime/chime_rdma_layout.h"
#include "chime/chime_local_key_lock.h"
#include "chime/chime_last_level_slot_snapshot.h"
#include "mart_common/varlen_kv.h"

#include "dmindex/rdma/native.h"
#include "dmindex/runtime/backends/mart/rdma_coordination.h"

#include <array>
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace chime_index {

enum class ChimeRecordReadPurpose : uint8_t {
  Other,
  Candidate,
  LeafFence,
  MaxKey,
  BatchedKey,
  LeafValue,
};

class ChimeRootEntry {
public:
  ChimeRootEntry() = default;

  static ChimeRootEntry make(uint16_t level, r_addr ptr) {
    ChimeRootEntry entry;
    entry.raw_ = (chime_pack_r_addr(ptr).raw() << kLevelBits) | level;
    return entry;
  }

  static ChimeRootEntry from_raw(uint64_t raw) {
    ChimeRootEntry entry;
    entry.raw_ = raw;
    return entry;
  }

  uint64_t raw() const { return raw_; }

  uint16_t level() const { return static_cast<uint16_t>(raw_ & kLevelMask); }

  ChimePackedGAddr packed_addr() const {
    return ChimePackedGAddr::from_raw(raw_ >> kLevelBits);
  }

  r_addr addr() const { return chime_unpack_r_addr(packed_addr()); }

  bool valid() const { return level() != 0 && packed_addr().valid(); }

private:
  static constexpr uint32_t kLevelBits = 16;
  static constexpr uint64_t kLevelMask = (1ULL << kLevelBits) - 1;

  uint64_t raw_ = 0;
};

static_assert(sizeof(ChimeRootEntry) == sizeof(uint64_t));

struct ChimeRdmaClientId {
  uint64_t machine_id = 0;
  uint64_t thread_id = 0;
  uint64_t coro_id = 0;
  uint64_t global_id = 0;
  uint64_t source_id = 0;
  uint64_t total_coro = 1;
  uint64_t coro_per_thread = 1;
};

enum class ChimePhaseBarrierMode : uint8_t {
  // Current compatibility mode: one representative client per CN advances a
  // monotonic FAA epoch barrier.
  ComputeNodeEpochFaa = 0,
  // SMART-compatible mode: every replay coroutine enters an ordered ticket
  // barrier and returns the shared counter to zero at stop.
  CoroutineTicket = 1,
};

[[nodiscard]] constexpr uint64_t chime_phase_barrier_participants(
    ChimePhaseBarrierMode mode, const ChimeRdmaClientId &id,
    uint64_t compute_nodes) noexcept {
  return mode == ChimePhaseBarrierMode::CoroutineTicket
             ? id.total_coro
             : compute_nodes;
}

struct ChimeRdmaOptions {
  r_addr root_entry = CHIME_ROOT_PTR;
  r_addr start_counter = START_PTR;
  r_addr ready_epoch = START_PTR + sizeof(uint64_t);
  r_addr failure_epoch = START_PTR + 2 * sizeof(uint64_t);
  r_addr failure_info = START_PTR + 3 * sizeof(uint64_t);
  // A non-zero epoch identifies one benchmark invocation. CN 0 rebuilds the
  // remote root, then publishes this value; the other CNs wait for the exact
  // epoch so an old root left by a persistent MN cannot be mistaken as ready.
  uint64_t run_epoch = 0;
  uint64_t coordination_timeout_seconds = 300;
  bool initialize_root = true;
  ChimePhaseBarrierMode phase_barrier_mode =
      ChimePhaseBarrierMode::ComputeNodeEpochFaa;
  uint64_t barrier_participants = 0;
  // Direct masked CAS loses liveness under the 2MN/16T4c Leaf-contention
  // workload. Standard verbs CAS is the production default; masked remains
  // available only for backend diagnostics.
  bool use_masked_lock_cas = false;
  bool lock_use_back_conn = false;
  uint64_t barrier_yield_us = 100;
  // A failed node-lock CAS always yields the coroutine once so the current
  // lock owner can run. A non-zero value additionally enforces a timed
  // retry_count * lock_retry_yield_us delay. Keep this separate from barrier
  // and structural retries so lock-contention experiments have one variable.
  uint64_t lock_retry_yield_us = 4;
  uint64_t max_read_retry = 100;
  uint64_t max_lock_retry = 1000000;
  uint64_t max_operation_retry = 100;
  uint64_t tree_cache_capacity = 1024;
  uint64_t idx_cache_capacity = 0;
  bool tree_cache_level1_only = false;
  bool tree_cache_leaf_parent_refresh = false;
  bool debug_put_stages = false;
  bool enable_cache_latency_stats = false;
  bool allow_inline_payload = true; // explicit external-record benchmark control
  bool track_page_allocations = false;
  bool track_invalid_references = false;
  // Payload-opaque terminal routes historically used Inline8 separators for
  // the fixed32 Stage B mechanism gate.  Stage C0 explicitly opts into
  // immutable out-of-place key records so a separator preserves the complete
  // variable-length key.  The default remains false for native CHIME and the
  // archived Stage B regression.
  bool terminal_force_remote_keys = false;
  // Variable-record leaf entries use the otherwise idle second eight bytes of
  // their payload union for a full-key hash. Point operations can reject hop
  // candidates locally before fetching their out-of-place KV records.
  bool enable_leaf_hash_filter = true;
};

enum class ChimeReadBytesPurpose : size_t { Root, Internal, Leaf, Record, Other, Count };

struct ChimeRdmaRuntimeStats {
  static constexpr size_t kMaxMemoryNodes = 8;
  [[nodiscard]] static size_t checked_memory_node(r_addr addr) {
    if (addr.mem_id >= kMaxMemoryNodes) {
      throw std::out_of_range(
          "CHIME runtime evidence address exceeds per-MN counter bounds");
    }
    return static_cast<size_t>(addr.mem_id);
  }
  // Awaited completion groups, classified by their signaled operation. These
  // counters are mutually exclusive: a doorbell contributes one group, while
  // every WQE inside it remains visible only in the semantic op counters.
  uint64_t read_completion_groups = 0;
  uint64_t write_completion_groups = 0;
  uint64_t atomic_completion_groups = 0;
  // Logical awaited read waves. This remains one when a known-address batch
  // is split by MN or doorbell capacity into several completion groups.
  uint64_t dependent_address_stages = 0;
  std::array<uint64_t, static_cast<size_t>(ChimeReadBytesPurpose::Count)> purpose_read_bytes{};
  uint64_t root_entry_reads = 0;
  uint64_t leaf_page_reads = 0;
  uint64_t leaf_page_decode_retries = 0;
  uint64_t leaf_page_decode_failures = 0;
  uint64_t internal_page_reads = 0;
  uint64_t internal_page_decode_retries = 0;
  uint64_t internal_page_decode_failures = 0;
  uint64_t leaf_segment_reads = 0;
  uint64_t leaf_segment_read_segments = 0;
  uint64_t leaf_segment_prefix_reads = 0;
  uint64_t leaf_segment_prefix_bytes = 0;
  uint64_t leaf_segment_decode_failures = 0;
  uint64_t doorbell_read_batches = 0;
  uint64_t doorbell_read_ops = 0;
  uint64_t doorbell_read_bytes = 0;
  uint64_t doorbell_write_batches = 0;
  uint64_t doorbell_write_ops = 0;
  uint64_t doorbell_write_bytes = 0;
  uint64_t leaf_page_writes = 0;
  uint64_t leaf_segment_write_batches = 0;
  uint64_t leaf_segment_write_ops = 0;
  uint64_t internal_page_writes = 0;
  uint64_t record_writes = 0;
  uint64_t record_write_bytes = 0;
  // Append-only arena debt owned specifically by payload-opaque terminal
  // separators.  These records are never reclaimed or address-reused.
  uint64_t terminal_key_record_writes = 0;
  uint64_t terminal_key_record_bytes = 0;
  uint64_t bounded_cursor_calls = 0;
  uint64_t bounded_cursor_hits = 0;
  uint64_t bounded_cursor_misses = 0;
  uint64_t bounded_cursor_rebuilds = 0;
  uint64_t bounded_cursor_same_parent = 0;
  uint64_t bounded_cursor_cross_sibling = 0;
  uint64_t bounded_cursor_cross_ancestor = 0;
  uint64_t bounded_cursor_ancestor_ascents = 0;
  uint64_t bounded_cursor_ancestor_descents = 0;
  uint64_t bounded_cursor_root_changed = 0;
  uint64_t bounded_cursor_page_changed = 0;
  uint64_t bounded_cursor_true_eos = 0;
  uint64_t bounded_cursor_hard_conflicts = 0;
  uint64_t bounded_cursor_root_reads = 0;
  uint64_t bounded_cursor_internal_page_reads = 0;
  uint64_t bounded_cursor_separator_refs = 0;
  uint64_t bounded_cursor_read_wqes = 0;
  uint64_t bounded_cursor_read_bytes = 0;
  uint64_t bounded_cursor_read_completion_groups = 0;
  uint64_t bounded_cursor_dependent_stages = 0;
  uint64_t full_root_oracle_calls = 0;
  uint64_t full_root_oracle_read_wqes = 0;
  uint64_t full_root_oracle_read_bytes = 0;
  uint64_t full_root_oracle_dependent_stages = 0;
  std::array<uint64_t, kMaxMemoryNodes> read_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> read_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> write_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> write_bytes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> atomic_ops_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> record_writes_by_mn{};
  std::array<uint64_t, kMaxMemoryNodes> record_write_bytes_by_mn{};
  uint64_t unlock_writes = 0;
  uint64_t root_entry_cas_attempts = 0;
  uint64_t root_entry_cas_successes = 0;
  uint64_t record_batch_calls = 0;
  uint64_t record_batch_records = 0;
  uint64_t record_batch_header_reads = 0;
  uint64_t record_batch_full_reads = 0;
  uint64_t candidate_record_reads = 0;
  uint64_t leaf_fence_record_reads = 0;
  uint64_t max_key_record_reads = 0;
  uint64_t batched_key_record_reads = 0;
  uint64_t leaf_value_record_reads = 0;
  uint64_t other_record_reads = 0;
  uint64_t leaf_hash_checks = 0;
  uint64_t leaf_hash_rejects = 0;
  uint64_t record_batch_rereads = 0;
  uint64_t record_key_batch_calls = 0;
  uint64_t record_key_batch_records = 0;
  uint64_t record_key_prefix_reads = 0;
  uint64_t record_key_prefix_bytes = 0;
  uint64_t record_key_full_records = 0;
  uint64_t record_key_reads = 0;
  uint64_t record_key_bytes = 0;
  uint64_t tree_cache_searches = 0;
  uint64_t tree_cache_hits = 0;
  uint64_t tree_cache_lookup_calls = 0;
  uint64_t tree_cache_lookup_ns = 0;
  uint64_t tree_cache_fills = 0;
  uint64_t tree_cache_invalidations = 0;
  uint64_t tree_cache_stale_internal_fences = 0;
  uint64_t tree_cache_leaf_parent_refreshes = 0;
  uint64_t tree_cache_leaf_parent_refresh_routes = 0;
  uint64_t tree_cache_leaf_parent_refresh_same_child = 0;
  uint64_t tree_cache_leaf_parent_refresh_failures = 0;
  uint64_t tree_cache_range_searches = 0;
  uint64_t tree_cache_range_hits = 0;
  uint64_t tree_cache_range_misses = 0;
  uint64_t idx_cache_searches = 0;
  uint64_t idx_cache_hits = 0;
  uint64_t idx_cache_lookup_calls = 0;
  uint64_t idx_cache_lookup_ns = 0;
  uint64_t idx_cache_misses = 0;
  uint64_t idx_cache_stale_hits = 0;
  uint64_t idx_cache_fills = 0;
  uint64_t idx_cache_invalidations = 0;
  uint64_t direct_leaf_slot_searches = 0;
  uint64_t direct_leaf_slot_hits = 0;
  uint64_t direct_leaf_slot_misses = 0;
  uint64_t direct_leaf_slot_stale = 0;
  uint64_t direct_leaf_slot_fills = 0;
  uint64_t direct_leaf_slot_invalidations = 0;
  uint64_t common_slot_searches = 0;
  uint64_t common_slot_hits = 0;
  uint64_t common_slot_misses = 0;
  uint64_t common_slot_stale = 0;
  uint64_t common_slot_fills = 0;
  uint64_t common_slot_invalidations = 0;
  uint64_t common_slot_speculative_record_reads = 0;
  uint64_t common_slot_same_mn_validations = 0;
  uint64_t common_slot_cross_mn_validations = 0;
  uint64_t common_slot_same_mn_combined_attempts = 0;
  uint64_t common_slot_same_mn_combined_hits = 0;
  uint64_t common_slot_same_mn_combined_fallbacks = 0;
  uint64_t common_slot_same_mn_combined_wqes = 0;
  uint64_t common_slot_same_mn_combined_bytes = 0;
  uint64_t range_hint_leaf_reads = 0;
  uint64_t range_hint_leaf_segments = 0;
  uint64_t range_exact_probe_keys = 0;
  uint64_t range_exact_probe_retries = 0;
  uint64_t range_fallbacks = 0;
  uint64_t range_stale_fallbacks = 0;
  uint64_t put_attempts = 0;
  uint64_t put_retries = 0;
  uint64_t leaf_path_sibling_follows = 0;
  uint64_t internal_path_sibling_follows = 0;
  uint64_t leaf_fence_misses = 0;
  uint64_t internal_fence_misses = 0;
  uint64_t lock_attempts = 0;
  uint64_t lock_successes = 0;
  uint64_t lock_wait_retries = 0;
  uint64_t lock_timeouts = 0;
  uint64_t leaf_lock_timeouts = 0;
  uint64_t internal_lock_timeouts = 0;
  uint64_t local_key_lock_acquires = 0;
  uint64_t local_key_lock_waits = 0;
  uint64_t local_key_lock_wait_yields = 0;
  uint64_t local_key_lock_publishers = 0;
  uint64_t local_key_lock_combined = 0;
  uint64_t local_key_lock_hash_conflicts = 0;

  void record_dependent_address_stage(uint64_t logical_reads = 1) noexcept {
    if (logical_reads != 0) ++dependent_address_stages;
  }

  void merge(const ChimeRdmaRuntimeStats &other) {
    read_completion_groups += other.read_completion_groups;
    write_completion_groups += other.write_completion_groups;
    atomic_completion_groups += other.atomic_completion_groups;
    dependent_address_stages += other.dependent_address_stages;
    for (size_t i=0;i<purpose_read_bytes.size();++i) purpose_read_bytes[i]+=other.purpose_read_bytes[i];
    root_entry_reads += other.root_entry_reads;
    leaf_page_reads += other.leaf_page_reads;
    leaf_page_decode_retries += other.leaf_page_decode_retries;
    leaf_page_decode_failures += other.leaf_page_decode_failures;
    internal_page_reads += other.internal_page_reads;
    internal_page_decode_retries += other.internal_page_decode_retries;
    internal_page_decode_failures += other.internal_page_decode_failures;
    leaf_segment_reads += other.leaf_segment_reads;
    leaf_segment_read_segments += other.leaf_segment_read_segments;
    leaf_segment_prefix_reads += other.leaf_segment_prefix_reads;
    leaf_segment_prefix_bytes += other.leaf_segment_prefix_bytes;
    leaf_segment_decode_failures += other.leaf_segment_decode_failures;
    doorbell_read_batches += other.doorbell_read_batches;
    doorbell_read_ops += other.doorbell_read_ops;
    doorbell_read_bytes += other.doorbell_read_bytes;
    doorbell_write_batches += other.doorbell_write_batches;
    doorbell_write_ops += other.doorbell_write_ops;
    doorbell_write_bytes += other.doorbell_write_bytes;
    leaf_page_writes += other.leaf_page_writes;
    leaf_segment_write_batches += other.leaf_segment_write_batches;
    leaf_segment_write_ops += other.leaf_segment_write_ops;
    internal_page_writes += other.internal_page_writes;
    record_writes += other.record_writes;
    record_write_bytes += other.record_write_bytes;
    terminal_key_record_writes += other.terminal_key_record_writes;
    terminal_key_record_bytes += other.terminal_key_record_bytes;
    bounded_cursor_calls += other.bounded_cursor_calls;
    bounded_cursor_hits += other.bounded_cursor_hits;
    bounded_cursor_misses += other.bounded_cursor_misses;
    bounded_cursor_rebuilds += other.bounded_cursor_rebuilds;
    bounded_cursor_same_parent += other.bounded_cursor_same_parent;
    bounded_cursor_cross_sibling += other.bounded_cursor_cross_sibling;
    bounded_cursor_cross_ancestor += other.bounded_cursor_cross_ancestor;
    bounded_cursor_ancestor_ascents += other.bounded_cursor_ancestor_ascents;
    bounded_cursor_ancestor_descents += other.bounded_cursor_ancestor_descents;
    bounded_cursor_root_changed += other.bounded_cursor_root_changed;
    bounded_cursor_page_changed += other.bounded_cursor_page_changed;
    bounded_cursor_true_eos += other.bounded_cursor_true_eos;
    bounded_cursor_hard_conflicts += other.bounded_cursor_hard_conflicts;
    bounded_cursor_root_reads += other.bounded_cursor_root_reads;
    bounded_cursor_internal_page_reads += other.bounded_cursor_internal_page_reads;
    bounded_cursor_separator_refs += other.bounded_cursor_separator_refs;
    bounded_cursor_read_wqes += other.bounded_cursor_read_wqes;
    bounded_cursor_read_bytes += other.bounded_cursor_read_bytes;
    bounded_cursor_read_completion_groups +=
        other.bounded_cursor_read_completion_groups;
    bounded_cursor_dependent_stages += other.bounded_cursor_dependent_stages;
    full_root_oracle_calls += other.full_root_oracle_calls;
    full_root_oracle_read_wqes += other.full_root_oracle_read_wqes;
    full_root_oracle_read_bytes += other.full_root_oracle_read_bytes;
    full_root_oracle_dependent_stages +=
        other.full_root_oracle_dependent_stages;
    for (size_t i = 0; i < kMaxMemoryNodes; ++i) {
      read_ops_by_mn[i] += other.read_ops_by_mn[i];
      read_bytes_by_mn[i] += other.read_bytes_by_mn[i];
      write_ops_by_mn[i] += other.write_ops_by_mn[i];
      write_bytes_by_mn[i] += other.write_bytes_by_mn[i];
      atomic_ops_by_mn[i] += other.atomic_ops_by_mn[i];
      record_writes_by_mn[i] += other.record_writes_by_mn[i];
      record_write_bytes_by_mn[i] += other.record_write_bytes_by_mn[i];
    }
    unlock_writes += other.unlock_writes;
    root_entry_cas_attempts += other.root_entry_cas_attempts;
    root_entry_cas_successes += other.root_entry_cas_successes;
    record_batch_calls += other.record_batch_calls;
    record_batch_records += other.record_batch_records;
    record_batch_header_reads += other.record_batch_header_reads;
    record_batch_full_reads += other.record_batch_full_reads;
    candidate_record_reads += other.candidate_record_reads;
    leaf_fence_record_reads += other.leaf_fence_record_reads;
    max_key_record_reads += other.max_key_record_reads;
    batched_key_record_reads += other.batched_key_record_reads;
    leaf_value_record_reads += other.leaf_value_record_reads;
    other_record_reads += other.other_record_reads;
    leaf_hash_checks += other.leaf_hash_checks;
    leaf_hash_rejects += other.leaf_hash_rejects;
    record_batch_rereads += other.record_batch_rereads;
    record_key_batch_calls += other.record_key_batch_calls;
    record_key_batch_records += other.record_key_batch_records;
    record_key_prefix_reads += other.record_key_prefix_reads;
    record_key_prefix_bytes += other.record_key_prefix_bytes;
    record_key_full_records += other.record_key_full_records;
    record_key_reads += other.record_key_reads;
    record_key_bytes += other.record_key_bytes;
    tree_cache_searches += other.tree_cache_searches;
    tree_cache_hits += other.tree_cache_hits;
    tree_cache_lookup_calls += other.tree_cache_lookup_calls;
    tree_cache_lookup_ns += other.tree_cache_lookup_ns;
    tree_cache_fills += other.tree_cache_fills;
    tree_cache_invalidations += other.tree_cache_invalidations;
    tree_cache_stale_internal_fences +=
        other.tree_cache_stale_internal_fences;
    tree_cache_leaf_parent_refreshes +=
        other.tree_cache_leaf_parent_refreshes;
    tree_cache_leaf_parent_refresh_routes +=
        other.tree_cache_leaf_parent_refresh_routes;
    tree_cache_leaf_parent_refresh_same_child +=
        other.tree_cache_leaf_parent_refresh_same_child;
    tree_cache_leaf_parent_refresh_failures +=
        other.tree_cache_leaf_parent_refresh_failures;
    tree_cache_range_searches += other.tree_cache_range_searches;
    tree_cache_range_hits += other.tree_cache_range_hits;
    tree_cache_range_misses += other.tree_cache_range_misses;
    idx_cache_searches += other.idx_cache_searches;
    idx_cache_hits += other.idx_cache_hits;
    idx_cache_lookup_calls += other.idx_cache_lookup_calls;
    idx_cache_lookup_ns += other.idx_cache_lookup_ns;
    idx_cache_misses += other.idx_cache_misses;
    idx_cache_stale_hits += other.idx_cache_stale_hits;
    idx_cache_fills += other.idx_cache_fills;
    idx_cache_invalidations += other.idx_cache_invalidations;
    direct_leaf_slot_searches += other.direct_leaf_slot_searches;
    direct_leaf_slot_hits += other.direct_leaf_slot_hits;
    direct_leaf_slot_misses += other.direct_leaf_slot_misses;
    direct_leaf_slot_stale += other.direct_leaf_slot_stale;
    direct_leaf_slot_fills += other.direct_leaf_slot_fills;
    direct_leaf_slot_invalidations += other.direct_leaf_slot_invalidations;
    common_slot_searches += other.common_slot_searches;
    common_slot_hits += other.common_slot_hits;
    common_slot_misses += other.common_slot_misses;
    common_slot_stale += other.common_slot_stale;
    common_slot_fills += other.common_slot_fills;
    common_slot_invalidations += other.common_slot_invalidations;
    common_slot_speculative_record_reads +=
        other.common_slot_speculative_record_reads;
    common_slot_same_mn_validations +=
        other.common_slot_same_mn_validations;
    common_slot_cross_mn_validations +=
        other.common_slot_cross_mn_validations;
    common_slot_same_mn_combined_attempts +=
        other.common_slot_same_mn_combined_attempts;
    common_slot_same_mn_combined_hits +=
        other.common_slot_same_mn_combined_hits;
    common_slot_same_mn_combined_fallbacks +=
        other.common_slot_same_mn_combined_fallbacks;
    common_slot_same_mn_combined_wqes +=
        other.common_slot_same_mn_combined_wqes;
    common_slot_same_mn_combined_bytes +=
        other.common_slot_same_mn_combined_bytes;
    range_hint_leaf_reads += other.range_hint_leaf_reads;
    range_hint_leaf_segments += other.range_hint_leaf_segments;
    range_exact_probe_keys += other.range_exact_probe_keys;
    range_exact_probe_retries += other.range_exact_probe_retries;
    range_fallbacks += other.range_fallbacks;
    range_stale_fallbacks += other.range_stale_fallbacks;
    put_attempts += other.put_attempts;
    put_retries += other.put_retries;
    leaf_path_sibling_follows += other.leaf_path_sibling_follows;
    internal_path_sibling_follows += other.internal_path_sibling_follows;
    leaf_fence_misses += other.leaf_fence_misses;
    internal_fence_misses += other.internal_fence_misses;
    lock_attempts += other.lock_attempts;
    lock_successes += other.lock_successes;
    lock_wait_retries += other.lock_wait_retries;
    lock_timeouts += other.lock_timeouts;
    leaf_lock_timeouts += other.leaf_lock_timeouts;
    internal_lock_timeouts += other.internal_lock_timeouts;
    local_key_lock_acquires += other.local_key_lock_acquires;
    local_key_lock_waits += other.local_key_lock_waits;
    local_key_lock_wait_yields += other.local_key_lock_wait_yields;
    local_key_lock_publishers += other.local_key_lock_publishers;
    local_key_lock_combined += other.local_key_lock_combined;
    local_key_lock_hash_conflicts += other.local_key_lock_hash_conflicts;
  }

  ChimeRdmaRuntimeStats delta_since(const ChimeRdmaRuntimeStats &base) const;
};

struct ChimeRdmaStructureStats {
  std::array<uint64_t, kChimeLeafSpanSize + 1> leaf_occupancy_hist{};
  std::array<uint64_t, kChimeInternalSpanSize + 1>
      internal_occupancy_hist{};
  uint64_t leaf_pages = 0;
  uint64_t internal_pages = 0;
  uint64_t invalid_pages = 0;
  uint64_t leaf_capacity_entries = 0;
  uint64_t leaf_occupied_entries = 0;
  uint64_t internal_capacity_entries = 0;
  uint64_t internal_occupied_entries = 0;
  uint64_t reachable_page_bytes = 0;
  uint64_t reachable_record_count = 0;
  uint64_t reachable_record_bytes = 0;
  uint64_t unknown_record_lengths = 0;
  uint64_t fence_refs = 0;
  uint64_t fence_record_refs = 0;
  uint64_t fence_inline8_refs = 0;
  uint64_t fence_valid_keys = 0;
  uint64_t fence_invalid_keys = 0;
  uint64_t leaf_low_fences = 0;
  uint64_t leaf_high_fences = 0;
  uint64_t internal_low_fences = 0;
  uint64_t internal_high_fences = 0;
  uint64_t first_invalid_fence_ref_raw = 0;
  uint64_t first_invalid_fence_page_raw = 0;
  uint8_t first_invalid_fence_kind = 0;
  uint16_t root_level = 0;
};

enum class ChimeFenceAuditKind : uint8_t {
  LeafLow = 1,
  LeafHigh = 2,
  InternalLow = 3,
  InternalHigh = 4,
};

inline void chime_record_fence_audit(
    ChimeRdmaStructureStats &stats, uint64_t page_raw,
    ChimeFenceAuditKind kind, const ChimeRemoteKeyRef &ref,
    bool key_valid) {
  if (ref.kind == kChimePayloadEmpty) return;
  ++stats.fence_refs;
  if (ref.kind == kChimePayloadRecord) {
    ++stats.fence_record_refs;
  } else if (ref.kind == kChimePayloadInline8) {
    ++stats.fence_inline8_refs;
  }
  switch (kind) {
    case ChimeFenceAuditKind::LeafLow:
      ++stats.leaf_low_fences;
      break;
    case ChimeFenceAuditKind::LeafHigh:
      ++stats.leaf_high_fences;
      break;
    case ChimeFenceAuditKind::InternalLow:
      ++stats.internal_low_fences;
      break;
    case ChimeFenceAuditKind::InternalHigh:
      ++stats.internal_high_fences;
      break;
  }
  if (key_valid) {
    ++stats.fence_valid_keys;
    return;
  }
  ++stats.fence_invalid_keys;
  if (stats.first_invalid_fence_kind == 0) {
    stats.first_invalid_fence_kind = static_cast<uint8_t>(kind);
    stats.first_invalid_fence_page_raw = page_raw;
    stats.first_invalid_fence_ref_raw = ref.record;
  }
}

struct ChimeRdmaStageSink {
  void publish(std::string_view stage, uint64_t key_hash,
               uint64_t retry) noexcept {
    stage_len.store(stage.size(), std::memory_order_relaxed);
    stage_retry.store(retry, std::memory_order_relaxed);
    stage_key_hash.store(key_hash, std::memory_order_relaxed);
    stage_name.store(stage.data(), std::memory_order_release);
  }

  std::atomic<const char *> stage_name{nullptr};
  std::atomic<uint64_t> stage_len{0};
  std::atomic<uint64_t> stage_retry{UINT64_MAX};
  std::atomic<uint64_t> stage_key_hash{0};
};

// Diagnostic-only per-coroutine lock state. The client attaches this sink
// only when the replay in-flight watchdog is enabled. Formal runs leave the
// pointer null and do not execute these atomic publications.
struct ChimeLockOwnershipSink {
  void begin_wait(r_addr node, r_addr lock, bool is_leaf) noexcept {
    waiting_lock_raw.store(lock.to_u64(), std::memory_order_relaxed);
    waiting_is_leaf.store(is_leaf ? 1 : 0, std::memory_order_relaxed);
    waiting_retry.store(0, std::memory_order_relaxed);
    waiting_node_raw.store(node.to_u64(), std::memory_order_release);
  }

  void note_retry(uint64_t retry) noexcept {
    if ((retry & 4095ULL) == 0) {
      waiting_retry.store(retry, std::memory_order_relaxed);
    }
  }

  void acquired(r_addr node, bool is_leaf) noexcept {
    auto &held = is_leaf ? held_leaf_node_raw : held_internal_node_raw;
    held.store(node.to_u64(), std::memory_order_release);
    publish_critical_stage(is_leaf ? "lock.leaf.acquired"
                                   : "lock.internal.acquired");
    waiting_node_raw.store(0, std::memory_order_release);
  }

  void publish_critical_stage(std::string_view stage) noexcept {
    if (held_leaf_node_raw.load(std::memory_order_relaxed) == 0 &&
        held_internal_node_raw.load(std::memory_order_relaxed) == 0) {
      return;
    }
    critical_stage_len.store(stage.size(), std::memory_order_relaxed);
    critical_stage_name.store(stage.data(), std::memory_order_release);
  }

  void cancel_wait() noexcept {
    waiting_node_raw.store(0, std::memory_order_release);
  }

  void released(r_addr node) noexcept {
    const uint64_t raw = node.to_u64();
    uint64_t expected = raw;
    held_leaf_node_raw.compare_exchange_strong(
        expected, 0, std::memory_order_release, std::memory_order_relaxed);
    expected = raw;
    held_internal_node_raw.compare_exchange_strong(
        expected, 0, std::memory_order_release, std::memory_order_relaxed);
    if (held_leaf_node_raw.load(std::memory_order_relaxed) == 0 &&
        held_internal_node_raw.load(std::memory_order_relaxed) == 0) {
      critical_stage_name.store(nullptr, std::memory_order_release);
      critical_stage_len.store(0, std::memory_order_relaxed);
    }
  }

  std::atomic<uint64_t> waiting_node_raw{0};
  std::atomic<uint64_t> waiting_lock_raw{0};
  std::atomic<uint64_t> waiting_retry{0};
  std::atomic<uint64_t> held_leaf_node_raw{0};
  std::atomic<uint64_t> held_internal_node_raw{0};
  std::atomic<uint8_t> waiting_is_leaf{0};
  std::atomic<const char *> critical_stage_name{nullptr};
  std::atomic<uint64_t> critical_stage_len{0};
};

struct ChimeRemoteRecordView {
  bool is_valid = false;
  mart::KVRecordPointer pointer;
  uint64_t record_size = 0;
  char *record = nullptr;
  mart::Key key;
  mart::Value value;
};

// A key-only RDMA batch keeps its bytes in this coroutine's registered
// scratch buffer.  Hot fence/candidate comparisons can consume Slice views
// directly instead of allocating one OwnedBytes object per remote key.  The
// scratch mark is restored when the batch leaves scope; callers that need to
// retain a key (for example a shared cache fill) must copy it first.
struct ChimeBorrowedKeyBatch {
  ChimeBorrowedKeyBatch() = default;
  ChimeBorrowedKeyBatch(BufferAlloc *owner, uint64_t scratch_base)
      : owner(owner), scratch_base(scratch_base) {}
  ChimeBorrowedKeyBatch(const ChimeBorrowedKeyBatch &) = delete;
  ChimeBorrowedKeyBatch &operator=(const ChimeBorrowedKeyBatch &) = delete;
  ChimeBorrowedKeyBatch(ChimeBorrowedKeyBatch &&other) noexcept
      : keys(std::move(other.keys)),
        inline_keys(std::move(other.inline_keys)),
        owner(std::exchange(other.owner, nullptr)),
        scratch_base(other.scratch_base) {}
  ChimeBorrowedKeyBatch &operator=(ChimeBorrowedKeyBatch &&other) noexcept {
    if (this == &other) return *this;
    release();
    keys = std::move(other.keys);
    inline_keys = std::move(other.inline_keys);
    owner = std::exchange(other.owner, nullptr);
    scratch_base = other.scratch_base;
    return *this;
  }
  ~ChimeBorrowedKeyBatch() { release(); }

  void release() noexcept {
    if (owner != nullptr) {
      owner->ReSet(scratch_base);
      owner = nullptr;
    }
  }

  std::vector<std::optional<mart::Slice>> keys;
  // Inline-8 refs need stable backing storage just like remote scratch bytes.
  std::vector<uint64_t> inline_keys;
  BufferAlloc *owner = nullptr;
  uint64_t scratch_base = 0;
};

struct ChimeLeafReadResult {
  bool is_valid = false;
  r_addr leaf_addr = r_addr::Null();
  char *image = nullptr;
  ChimeRemoteLeafPage *page = nullptr;
  ChimeValock lock;
};

struct ChimeInternalReadResult {
  bool is_valid = false;
  r_addr internal_addr = r_addr::Null();
  char *image = nullptr;
  ChimeRemoteInternalPage *page = nullptr;
  ChimeValock lock;
};

struct ChimeWeakCursorFrame {
  r_addr internal_addr = r_addr::Null();
  uint16_t route_level = 0;
  uint8_t node_level = 0;
  uint8_t page_version = 0;
  int32_t slot = -1;
  r_addr child = r_addr::Null();
  std::vector<r_addr> ordered_children;
  r_addr sibling_addr = r_addr::Null();
};

struct ChimeWeakCursor {
  uint64_t run_epoch = 0;
  uint64_t root_raw = 0;
  mart::OwnedBytes current_lower;
  r_addr current_terminal = r_addr::Null();
  std::vector<ChimeWeakCursorFrame> frames;
};

enum class ChimeWeakCursorAdvanceKind : uint8_t {
  SameParent,
  AncestorNext,
  SiblingFallback,
  Rightmost,
};

struct ChimeWeakCursorAdvance {
  ChimeWeakCursorAdvanceKind kind = ChimeWeakCursorAdvanceKind::Rightmost;
  size_t source_frame = 0;
  r_addr target = r_addr::Null();
  uint8_t descend_level = 0;
  uint64_t ancestor_ascents = 0;
};

inline ChimeWeakCursorAdvance chime_plan_weak_cursor_advance(
    ChimeWeakCursor &cursor) {
  ChimeWeakCursorAdvance result;
  if (cursor.frames.empty()) return result;
  const size_t old_depth = cursor.frames.size();
  const size_t last = old_depth - 1;
  ChimeWeakCursorFrame &leaf_parent = cursor.frames[last];
  const int32_t current_pos = leaf_parent.slot + 1;
  if (current_pos + 1 <
      static_cast<int32_t>(leaf_parent.ordered_children.size())) {
    const size_t next_pos = static_cast<size_t>(current_pos + 1);
    leaf_parent.slot = static_cast<int32_t>(next_pos) - 1;
    leaf_parent.child = leaf_parent.ordered_children[next_pos];
    cursor.current_terminal = leaf_parent.child;
    result.kind = ChimeWeakCursorAdvanceKind::SameParent;
    result.source_frame = last;
    result.target = leaf_parent.child;
    result.descend_level = static_cast<uint8_t>(leaf_parent.node_level - 1);
    return result;
  }
  for (size_t frame_index = last; frame_index > 0; --frame_index) {
    ChimeWeakCursorFrame &frame = cursor.frames[frame_index - 1];
    const int32_t frame_pos = frame.slot + 1;
    if (frame_pos + 1 >= static_cast<int32_t>(frame.ordered_children.size()))
      continue;
    const size_t next_pos = static_cast<size_t>(frame_pos + 1);
    frame.slot = static_cast<int32_t>(next_pos) - 1;
    frame.child = frame.ordered_children[next_pos];
    cursor.frames.resize(frame_index);
    cursor.current_terminal = frame.child;
    result.kind = ChimeWeakCursorAdvanceKind::AncestorNext;
    result.source_frame = frame_index - 1;
    result.target = frame.child;
    result.descend_level = static_cast<uint8_t>(frame.node_level - 1);
    result.ancestor_ascents = last - (frame_index - 1);
    return result;
  }
  for (size_t frame_index = old_depth; frame_index > 0; --frame_index) {
    const ChimeWeakCursorFrame &frame = cursor.frames[frame_index - 1];
    if (frame.sibling_addr == r_addr::Null()) continue;
    cursor.frames.resize(frame_index - 1);
    result.kind = ChimeWeakCursorAdvanceKind::SiblingFallback;
    result.source_frame = frame_index - 1;
    result.target = frame.sibling_addr;
    result.descend_level = frame.node_level;
    result.ancestor_ascents = last - (frame_index - 1);
    return result;
  }
  return result;
}

struct ChimeLeafPathResult {
  bool is_valid = false;
  ChimeRootEntry root;
  uint16_t root_level = 0;
  r_addr leaf_addr = r_addr::Null();
  r_addr parent_internal_addr = r_addr::Null();
  uint16_t parent_root_level = 0;
  bool from_tree_cache = false;
  size_t tree_cache_index = 0;
  std::optional<ChimeWeakCursor> weak_cursor;
  ChimeLeafReadResult leaf;
};

// A rejected routing hint is not an authoritative empty range. Keep the
// normal cached route, but every retry must start at the root. Route/BeforeRetry
// are borrowed coroutine-local callbacks and must outlive this task.
template <typename Route, typename BeforeRetry>
task<ChimeLeafPathResult> chime_scan_path_with_root_retry(
    uint64_t max_root_retries, Route &route, BeforeRetry &before_retry) {
  ChimeLeafPathResult path = co_await route(true);
  if (path.is_valid) co_return path;
  for (uint64_t retry = 0; retry < max_root_retries; ++retry) {
    co_await before_retry(retry + 1);
    path = co_await route(false);
    if (path.is_valid) co_return path;
  }
  throw std::runtime_error("CHIME scan root routing retry budget exhausted");
}

struct ChimeTerminalPathResult {
  bool is_valid = false;
  ChimeRootEntry root;
  uint16_t root_level = 0;
  r_addr terminal_addr = r_addr::Null();
  r_addr parent_internal_addr = r_addr::Null();
  uint16_t parent_root_level = 0;
  bool from_tree_cache = false;
  size_t tree_cache_index = 0;
  std::optional<ChimeWeakCursor> weak_cursor;
};

struct ChimeTerminalRouteEntry {
  mart::OwnedBytes lower_key;
  r_addr terminal_addr = r_addr::Null();
};

// The payload layer creates this proof only after every fresh self-contained
// Page has been written and read back through its native validator.  It is a
// volatile hand-off token, not remote metadata and not crash-recovery state.
struct ChimeTerminalPayloadProof {
  uint64_t page_count = 0;
  uint64_t total_bytes = 0;
  uint64_t written_digest = 0;
  uint64_t verified_digest = 0;

  bool valid_for(size_t expected_pages) const {
    return page_count == expected_pages &&
           total_bytes == expected_pages * 8192ULL &&
           written_digest != 0 && written_digest == verified_digest;
  }
};

struct ChimeTerminalObsoleteProof {
  r_addr observed_terminal = r_addr::Null();
  uint64_t control_digest = 0;
  bool observed_obsolete = false;

  bool valid_for(r_addr expected_terminal) const {
    return observed_terminal == expected_terminal && control_digest != 0 &&
           observed_obsolete;
  }
};

inline bool chime_terminal_replacement_shape_valid(
    mart::Key old_lower_key, r_addr expected_old_terminal,
    const std::vector<ChimeTerminalRouteEntry> &fresh,
    const ChimeTerminalPayloadProof &payload_proof) {
  if (old_lower_key.len == 0 || expected_old_terminal == r_addr::Null() ||
      fresh.empty() || fresh.size() > kChimeInternalSpanSize + 1 ||
      !payload_proof.valid_for(fresh.size()) ||
      fresh.front().lower_key.slice().compare(old_lower_key) != 0)
    return false;
  for (size_t index = 0; index < fresh.size(); ++index) {
    const ChimeTerminalRouteEntry &entry = fresh[index];
    if (entry.lower_key.size() == 0 ||
        entry.terminal_addr == r_addr::Null() ||
        entry.terminal_addr == expected_old_terminal ||
        (entry.terminal_addr.p_addr &
         ((1ULL << kChimePackedAddrAlignBits) - 1)) != 0 ||
        (index != 0 &&
         fresh[index - 1].lower_key.slice().compare(
             entry.lower_key.slice()) >= 0))
      return false;
    for (size_t previous = 0; previous < index; ++previous)
      if (fresh[previous].terminal_addr == entry.terminal_addr) return false;
  }
  return true;
}

// Separator records are allocated once while preparing one logical payload
// replacement.  Every bounded retry reuses these immutable refs.  The context
// lives only on the publishing CN and deliberately provides no publisher-crash
// recovery contract.
struct ChimePreparedTerminalReplacement {
  mart::OwnedBytes old_lower_key;
  r_addr expected_old_terminal = r_addr::Null();
  std::vector<ChimeTerminalRouteEntry> fresh;
  std::vector<ChimeRemoteKeyRef> separators;
  ChimeTerminalPayloadProof payload_proof;
  ChimeTerminalObsoleteProof obsolete_proof;
  r_addr prepared_root_addr = r_addr::Null();
  bool prepared_root_written = false;
  std::shared_ptr<std::atomic_flag> publisher_active =
      std::make_shared<std::atomic_flag>();
};

inline bool chime_try_acquire_prepared_publisher(
    ChimePreparedTerminalReplacement &prepared) {
  return prepared.publisher_active != nullptr &&
         !prepared.publisher_active->test_and_set(std::memory_order_acq_rel);
}

inline void chime_release_prepared_publisher(
    ChimePreparedTerminalReplacement &prepared) {
  if (prepared.publisher_active != nullptr)
    prepared.publisher_active->clear(std::memory_order_release);
}

enum class ChimeInternalSameKeyPolicy : uint8_t {
  NativeOverwrite,
  TerminalRequireSameChild,
};

struct ChimeSameKeyDecision {
  bool overwrite = false;
  bool idempotent = false;
  bool hard_conflict = false;
};

inline ChimeSameKeyDecision chime_same_key_decision(
    ChimeInternalSameKeyPolicy policy, uint64_t current_child,
    uint64_t requested_child) {
  if (policy == ChimeInternalSameKeyPolicy::NativeOverwrite)
    return ChimeSameKeyDecision{true, false, false};
  if (current_child == requested_child)
    return ChimeSameKeyDecision{false, true, false};
  return ChimeSameKeyDecision{false, false, true};
}

enum class ChimePreparedRootRetryAction : uint8_t {
  ProceedNonRoot,
  CompletePreparedRoot,
  VerifyElevatedOwnership,
  HardConflict,
};

inline ChimePreparedRootRetryAction chime_prepared_root_retry_action(
    const ChimeRootEntry &root,
    const ChimePreparedTerminalReplacement &prepared) {
  if (!prepared.prepared_root_written)
    return ChimePreparedRootRetryAction::ProceedNonRoot;
  if (root.level() == 2 && root.addr() == prepared.prepared_root_addr)
    return ChimePreparedRootRetryAction::CompletePreparedRoot;
  if (root.level() > 2)
    return ChimePreparedRootRetryAction::VerifyElevatedOwnership;
  return ChimePreparedRootRetryAction::HardConflict;
}

struct ChimeTerminalOwnershipAudit {
  bool complete = false;
  bool hard_conflict = false;
  bool retry_required = false;
  uint64_t root_before = 0;
  uint64_t root_after = 0;
  uint64_t internal_pages_read = 0;
  uint64_t terminal_children = 0;
};

struct ChimeTerminalOwnershipObservation {
  std::optional<mart::OwnedBytes> lower_key;
  r_addr terminal_addr = r_addr::Null();
};

inline bool chime_same_physical_terminal(r_addr lhs, r_addr rhs) {
  return lhs.mem_id == rhs.mem_id && lhs.p_addr == rhs.p_addr;
}

inline bool chime_same_packed_terminal(uint64_t packed, r_addr terminal) {
  return packed == chime_pack_r_addr(terminal).raw();
}

inline bool chime_same_tagged_terminal(
    uint64_t lhs_child, uint8_t lhs_version,
    uint64_t rhs_child, uint8_t rhs_version) {
  return lhs_child == rhs_child && lhs_version == rhs_version;
}

enum class ChimeStrictSuccessorKind : uint8_t {
  Found,
  Rightmost,
  RetryRootAdvanced,
  HardConflict,
};

struct ChimeStrictSuccessorObservation {
  std::optional<mart::OwnedBytes> lower_key;
  r_addr terminal_addr = r_addr::Null();
};

struct ChimeStrictSuccessorResult {
  ChimeStrictSuccessorKind kind = ChimeStrictSuccessorKind::HardConflict;
  r_addr input_current = r_addr::Null();
  r_addr normalized_current = r_addr::Null();
  r_addr candidate = r_addr::Null();
  std::optional<mart::OwnedBytes> candidate_lower;
  uint64_t root_before = 0;
  uint64_t root_after = 0;
  uint64_t internal_pages_read = 0;
  uint64_t terminal_children = 0;
  uint64_t read_wqes = 0;
  uint64_t read_bytes = 0;
  uint64_t read_completion_groups = 0;
  uint64_t dependent_stages = 0;
  bool current_relocated = false;
};

enum class ChimeBoundedSuccessorKind : uint8_t {
  Found,
  Rightmost,
  RetryRootAdvanced,
  HardConflict,
};

struct ChimeTerminalCursorFrame {
  r_addr internal_addr = r_addr::Null();
  uint16_t route_level = 0;
  uint8_t node_level = 0;
  uint8_t page_version = 0;
  int32_t slot = -1;
  r_addr child = r_addr::Null();
  std::optional<mart::OwnedBytes> selected_lower;
  std::optional<r_addr> next_child_hint;
};

struct ChimeTerminalCursor {
  uint64_t run_epoch = 0;
  uint64_t root_raw = 0;
  mart::OwnedBytes current_lower;
  r_addr current_terminal = r_addr::Null();
  std::vector<ChimeTerminalCursorFrame> frames;
};

struct ChimeBoundedSuccessorResult {
  ChimeBoundedSuccessorKind kind = ChimeBoundedSuccessorKind::HardConflict;
  r_addr candidate = r_addr::Null();
  std::optional<mart::OwnedBytes> candidate_lower;
  uint64_t root_before = 0;
  uint64_t root_after = 0;
  uint64_t root_reads = 0;
  uint64_t internal_pages_read = 0;
  uint64_t separator_refs_read = 0;
  uint64_t read_wqes = 0;
  uint64_t read_bytes = 0;
  uint64_t read_completion_groups = 0;
  uint64_t dependent_stages = 0;
  uint64_t ancestor_ascents = 0;
  uint64_t ancestor_descents = 0;
  bool cursor_hit = false;
  bool cursor_miss = false;
  bool cursor_rebuilt = false;
  bool same_parent = false;
  bool cross_sibling = false;
  bool cross_ancestor = false;
  bool current_relocated = false;
  bool root_changed = false;
  bool page_changed = false;
};

struct ChimeBoundedCursorComplexity {
  uint64_t terminals = 0;
  uint64_t level1_pages = 0;
  uint64_t height = 0;
  uint64_t rebuilds = 0;
  uint64_t root_reads_upper = 0;
  uint64_t internal_page_reads_upper = 0;
  uint64_t separator_refs_upper = 0;
  uint64_t full_root_oracle_calls = 0;
};

inline ChimeBoundedCursorComplexity chime_bounded_cursor_complexity(
    uint64_t terminals, uint64_t level1_pages, uint64_t height,
    uint64_t rebuilds) {
  ChimeBoundedCursorComplexity result;
  result.terminals = terminals;
  result.level1_pages = level1_pages;
  result.height = height;
  result.rebuilds = rebuilds;
  const uint64_t edges = terminals == 0 ? 0 : terminals - 1;
  const uint64_t boundaries = level1_pages == 0 ? 0 : level1_pages - 1;
  result.root_reads_upper = 2 + 2 * edges + 2 * rebuilds;
  result.internal_page_reads_upper =
      height + edges + boundaries + rebuilds * height;
  result.separator_refs_upper =
      64 * height + edges + 2 * boundaries + rebuilds * 64 * height;
  return result;
}

enum class ChimeSuccessorHintKind : uint8_t {
  ValidatedFast,
  StaleFastRecovered,
  NullFallbackRecovered,
  TrueRightmost,
  RetryRootAdvanced,
  HardConflict,
};

struct ChimeSuccessorHintDecision {
  ChimeSuccessorHintKind kind = ChimeSuccessorHintKind::HardConflict;
  bool hint_nonnull = false;
  bool hint_validated = false;
  bool hint_stale = false;
  bool hint_null = false;
  bool recovered = false;
  bool true_rightmost = false;
};

inline ChimeSuccessorHintDecision chime_accept_successor_hint(
    std::optional<r_addr> hint, const ChimeStrictSuccessorResult &proof) {
  ChimeSuccessorHintDecision decision;
  decision.hint_nonnull = hint.has_value();
  decision.hint_null = !hint.has_value();
  if (proof.kind == ChimeStrictSuccessorKind::RetryRootAdvanced) {
    decision.kind = ChimeSuccessorHintKind::RetryRootAdvanced;
    return decision;
  }
  if (proof.kind == ChimeStrictSuccessorKind::HardConflict) return decision;
  if (proof.kind == ChimeStrictSuccessorKind::Rightmost) {
    decision.kind = ChimeSuccessorHintKind::TrueRightmost;
    decision.hint_stale = hint.has_value();
    decision.true_rightmost = true;
    return decision;
  }
  if (proof.candidate == r_addr::Null() ||
      !proof.candidate_lower.has_value())
    return decision;
  decision.recovered = !hint.has_value() ||
                       !chime_same_physical_terminal(*hint, proof.candidate);
  if (!hint.has_value()) {
    decision.kind = ChimeSuccessorHintKind::NullFallbackRecovered;
    return decision;
  }
  if (chime_same_physical_terminal(*hint, proof.candidate)) {
    decision.kind = ChimeSuccessorHintKind::ValidatedFast;
    decision.hint_validated = true;
    return decision;
  }
  decision.kind = ChimeSuccessorHintKind::StaleFastRecovered;
  decision.hint_stale = true;
  return decision;
}

inline ChimeStrictSuccessorResult chime_strict_successor_decide(
    mart::Key current_lower, r_addr input_current, r_addr direct_current,
    std::vector<ChimeStrictSuccessorObservation> observations,
    std::optional<r_addr> direct_candidate, bool require_candidate_route,
    bool root_stable) {
  ChimeStrictSuccessorResult result;
  result.input_current = input_current;
  result.normalized_current = direct_current;
  result.current_relocated =
      !chime_same_physical_terminal(input_current, direct_current);
  if (!root_stable) {
    result.kind = ChimeStrictSuccessorKind::RetryRootAdvanced;
    return result;
  }
  if (current_lower.len == 0 || direct_current == r_addr::Null()) return result;
  for (auto &observation : observations) {
    if (!observation.lower_key.has_value() &&
        chime_same_physical_terminal(observation.terminal_addr,
                                     direct_current)) {
      observation.lower_key = mart::OwnedBytes(current_lower);
    }
  }
  std::sort(observations.begin(), observations.end(),
            [](const auto &lhs, const auto &rhs) {
              if (!lhs.lower_key.has_value() && !rhs.lower_key.has_value())
                return lhs.terminal_addr < rhs.terminal_addr;
              if (!lhs.lower_key.has_value()) return true;
              if (!rhs.lower_key.has_value()) return false;
              return lhs.lower_key->slice().compare(rhs.lower_key->slice()) < 0;
            });
  std::set<std::pair<uint8_t, uint64_t>> physical;
  std::optional<mart::OwnedBytes> previous_lower;
  uint64_t current_owners = 0;
  for (const auto &observation : observations) {
    if (observation.terminal_addr == r_addr::Null() ||
        !physical.emplace(observation.terminal_addr.mem_id,
                          observation.terminal_addr.p_addr).second)
      return result;
    if (chime_same_physical_terminal(observation.terminal_addr,
                                     direct_current))
      ++current_owners;
    if (!observation.lower_key.has_value()) continue;
    if (previous_lower.has_value() &&
        previous_lower->slice().compare(observation.lower_key->slice()) >= 0)
      return result;
    previous_lower = observation.lower_key;
    if (!result.candidate_lower.has_value() &&
        observation.lower_key->slice().compare(current_lower) > 0) {
      result.candidate_lower = observation.lower_key;
      result.candidate = observation.terminal_addr;
    }
  }
  if (current_owners != 1) return result;
  if (!result.candidate_lower.has_value()) {
    result.kind = ChimeStrictSuccessorKind::Rightmost;
    return result;
  }
  if (result.candidate == r_addr::Null() ||
      chime_same_physical_terminal(result.candidate, direct_current))
    return result;
  if (require_candidate_route &&
      (!direct_candidate.has_value() ||
       !chime_same_physical_terminal(*direct_candidate, result.candidate)))
    return result;
  result.kind = ChimeStrictSuccessorKind::Found;
  return result;
}

inline bool chime_terminal_ownership_matches(
    const std::vector<ChimeTerminalRouteEntry> &expected,
    const std::vector<ChimeTerminalOwnershipObservation> &observed,
    const std::vector<r_addr> &routed) {
  if (expected.empty() || routed.size() != expected.size()) return false;
  for (size_t index = 0; index < expected.size(); ++index) {
    if (routed[index] != expected[index].terminal_addr) return false;
    uint64_t physical_owners = 0;
    uint64_t exact_separator_owners = 0;
    for (const ChimeTerminalOwnershipObservation &owner : observed) {
      if (owner.terminal_addr == expected[index].terminal_addr)
        ++physical_owners;
      if (!owner.lower_key.has_value() ||
          owner.lower_key->slice().compare(
              expected[index].lower_key.slice()) != 0)
        continue;
      if (owner.terminal_addr != expected[index].terminal_addr) return false;
      ++exact_separator_owners;
    }
    if (physical_owners != 1) return false;
    if ((index == 0 && exact_separator_owners > 1) ||
        (index != 0 && exact_separator_owners != 1))
      return false;
  }
  return true;
}

struct ChimeTerminalPublishResult {
  bool applied = false;
  bool idempotent = false;
  bool hard_conflict = false;
  bool root_created = false;
  bool separator_inserted = false;
  bool left_replaced = false;
  bool retry_required = false;
  uint32_t separators_inserted = 0;
  uint32_t fresh_terminal_count = 0;
  r_addr old_terminal_addr = r_addr::Null();
  r_addr left_terminal_addr = r_addr::Null();
  r_addr right_terminal_addr = r_addr::Null();
  r_addr new_root_addr = r_addr::Null();
};

struct ChimeLeafProbeResult {
  bool in_fence = true;
  bool right_of_fence = false;
  bool invalid_reference = false;
  std::optional<uint32_t> slot;
};

enum class ChimeInvalidReferencePurpose : uint8_t {
  None = 0,
  LeafLowFence = 1,
  LeafHighFence = 2,
  LeafCandidate = 3,
};

struct ChimeInvalidReferenceDiagnostic {
  bool valid = false;
  ChimeInvalidReferencePurpose purpose = ChimeInvalidReferencePurpose::None;
  uint64_t source_id = 0;
  r_addr leaf_addr = r_addr::Null();
  ChimeRemoteKeyRef ref;
  uint32_t slot = UINT32_MAX;
};

class ChimeInvalidReferenceRecorder {
public:
  void record_first(bool enabled, ChimeInvalidReferencePurpose purpose,
                    uint64_t source_id, r_addr leaf_addr,
                    ChimeRemoteKeyRef ref, uint32_t slot = UINT32_MAX) {
    if (!enabled || diagnostic_.valid) {
      return;
    }
    diagnostic_ = ChimeInvalidReferenceDiagnostic{
        true, purpose, source_id, leaf_addr, ref, slot};
  }

  const ChimeInvalidReferenceDiagnostic &diagnostic() const {
    return diagnostic_;
  }

private:
  ChimeInvalidReferenceDiagnostic diagnostic_;
};

struct ChimeHopVersionCoverageAudit {
  bool relocation_observed = false;
  bool uncovered_hop_owner = false;
  uint32_t home_slot = UINT32_MAX;
  uint32_t payload_slot = UINT32_MAX;
  uint32_t first_uncovered_slot = UINT32_MAX;
  uint64_t inserted_keys = 0;
};

// Deterministic no-network audit of the production hopscotch planner. It does
// not mutate any live client or remote state.
ChimeHopVersionCoverageAudit chime_audit_hop_version_coverage();

// Immutable leaf payload prepared once for one logical put(). For variable
// length KV, put() persists the out-of-place record before routing and every
// retry/split path reuses the same pointer. The record may remain unpublished
// if the operation ultimately fails; CHIME currently does not reclaim old or
// unpublished KV records.
struct ChimePreparedLeafPayload {
  ChimeRemoteLeafEntry payload;
  mart::KVRecordPointer record;
};

struct ChimeNodeLock {
  bool locked = false;
  r_addr node_addr = r_addr::Null();
  r_addr lock_addr = r_addr::Null();
  ChimeValock old_lock;
  uint64_t retry_count = 0;
};

struct ChimeLeafMutationResult {
  bool applied = false;
  bool inserted = false;
  bool updated = false;
  bool root_split = false;
  bool split_required = false;
  bool retry_required = false;
  r_addr leaf_addr = r_addr::Null();
  r_addr parent_internal_addr = r_addr::Null();
  r_addr sibling_leaf_addr = r_addr::Null();
  r_addr new_root_addr = r_addr::Null();
  uint32_t start_idx = 0;
  uint32_t entry_count = 0;
  mart::KVRecordPointer record;
  ChimeValock old_lock;
  ChimeValock new_lock;
};

struct ChimeInternalMutationResult {
  bool applied = false;
  bool idempotent = false;
  bool hard_conflict = false;
  bool split_required = false;
  bool retry_required = false;
  r_addr internal_addr = r_addr::Null();
  r_addr sibling_addr = r_addr::Null();
  uint32_t insert_idx = 0;
  ChimeRemoteKeyRef separator;
  ChimeValock old_lock;
  ChimeValock new_lock;
};

class ChimeRdmaClient {
 public:
  dmindex::perf::Perf perf; // owned by this source/coroutine; reset at phase boundaries
public:
  ChimeRdmaClient(ChimeRdmaClientId id, rdma_client *worker, rdma_ctx *ctx,
                  BufferAlloc *buffer_alloc, RAlloc *remote_alloc,
                  ChimeRdmaOptions options = {},
                  ChimeRdmaTreeCache *tree_cache = nullptr,
                  ChimeRdmaIdxCache *idx_cache = nullptr,
                  ChimeRdmaDirectLeafSlotCache *direct_leaf_slot_cache = nullptr,
                  ChimeLocalKeyLockTable *local_key_locks = nullptr,
                  RAlloc *record_alloc = nullptr,
                  dmindex::cache::LastLevelSlotSnapshotCache
                      *common_slot_cache = nullptr);

  const ChimeRdmaClientId &id() const { return id_; }
  const ChimeRdmaRuntimeStats &runtime_stats() const {
    return runtime_stats_;
  }
  const ChimeRemotePageAllocatorStats &page_allocator_stats() const {
    return page_allocator_.stats();
  }
  const std::vector<ChimeRemotePageInterval> &page_allocation_intervals() const {
    return page_allocator_.intervals();
  }
  ChimeRemotePageAddressMatch classify_page_address(r_addr target) const {
    return page_allocator_.classify(target);
  }
  const ChimeInvalidReferenceDiagnostic &invalid_reference_diagnostic() const {
    return invalid_reference_recorder_.diagnostic();
  }
  void set_stage_sink(ChimeRdmaStageSink *stage_sink) {
    stage_sink_ = stage_sink;
  }
  void set_lock_ownership_sink(ChimeLockOwnershipSink *sink) {
    lock_ownership_sink_ = sink;
  }
  void set_coordination_stage(mart_rdma::CoordinationStage stage) {
    coordination_stage_.store(stage, std::memory_order_release);
  }

  task<> init();
  task<> start();
  task<> stop();
  task<> publish_coordination_failure();

  task<ChimeLeafMutationResult> put(mart::Key key, mart::Value value);
  task<ChimeLeafMutationResult>
  try_put_without_split(mart::Key key,
                        const ChimePreparedLeafPayload &prepared);
  task<ChimeLeafMutationResult>
  try_put_with_root_split(mart::Key key,
                          const ChimePreparedLeafPayload &prepared);
  task<ChimeLeafMutationResult>
  try_put_with_leaf_split(mart::Key key,
                          const ChimePreparedLeafPayload &prepared);
  task<ChimeInternalMutationResult>
  insert_internal_without_split(r_addr internal_addr,
                                ChimeRemoteKeyRef separator,
                                r_addr child_addr,
                                ChimeInternalSameKeyPolicy same_key_policy =
                                    ChimeInternalSameKeyPolicy::NativeOverwrite);
  task<ChimeInternalMutationResult>
  insert_internal_with_split(r_addr internal_addr,
                             ChimeRemoteKeyRef separator,
                             r_addr child_addr,
                             ChimeInternalSameKeyPolicy same_key_policy =
                                 ChimeInternalSameKeyPolicy::NativeOverwrite);
  task<mart::KVRecordPointer> append_record(mart::Key key,
                                            mart::Value value);
  task<ChimeRootEntry> read_root_entry();
  task<ChimeRemoteRecordView> read_record(
      mart::KVRecordPointer pointer,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::Other);
  task<ChimeLeafReadResult> read_leaf_page(r_addr leaf_addr,
                                           bool include_lock);
  task<ChimeInternalReadResult> read_internal_page(r_addr internal_addr,
                                                   bool include_lock);
  task<ChimeLeafPathResult> find_leaf_path(mart::Key key, bool include_lock,
                                           bool read_leaf = true,
                                           bool capture_cursor = false,
                                           bool allow_tree_cache_start = true);
  // Payload-opaque upper-route API. A level-1 child is a self-contained
  // payload Page/Extent address; these methods never read a CHIME Leaf and
  // never consult or maintain IdxCache.
  task<ChimeTerminalPathResult> find_terminal_path(mart::Key key);
  task<ChimeTerminalPathResult> find_terminal_path_with_cursor(mart::Key key);
  task<std::optional<r_addr>> peek_next_terminal_hint(
      mart::Key current_lower_key, r_addr current_terminal);
  task<std::optional<r_addr>> find_next_terminal(mart::Key current_lower_key,
                                                  r_addr current_terminal);
  task<ChimeBoundedSuccessorResult> find_weak_successor_terminal(
      mart::Key current_lower_key, r_addr current_terminal);
  task<ChimeStrictSuccessorResult> find_strict_successor_terminal(
      mart::Key current_lower_key, r_addr current_terminal);
  task<ChimeBoundedSuccessorResult> find_bounded_successor_terminal(
      mart::Key current_lower_key, r_addr current_terminal);
  task<bool> install_terminal_snapshot(
      const std::vector<ChimeTerminalRouteEntry> &entries);
  bool invalidate_terminal_hint(const ChimeTerminalPathResult &path);
  task<ChimeTerminalPublishResult>
  publish_terminal_split(mart::Key old_lower_key, mart::Key separator_key,
                         r_addr expected_old_terminal,
                         r_addr fresh_left_terminal,
                         r_addr fresh_right_terminal);
  task<std::optional<ChimePreparedTerminalReplacement>>
  prepare_terminal_replacement(
      mart::Key old_lower_key, r_addr expected_old_terminal,
      std::vector<ChimeTerminalRouteEntry> fresh,
      ChimeTerminalPayloadProof payload_proof);
  bool attach_terminal_obsolete_proof(
      ChimePreparedTerminalReplacement &prepared,
      ChimeTerminalObsoleteProof obsolete_proof);
  task<ChimeTerminalPublishResult> publish_prepared_terminal_replacement(
      ChimePreparedTerminalReplacement &prepared);
  task<std::optional<r_addr>>
  refresh_cached_leaf_parent(mart::Key key, const ChimeLeafPathResult &path,
                             r_addr current_leaf_addr);
  task<ChimeNodeLock> lock_leaf(r_addr leaf_addr);
  task<ChimeNodeLock> lock_internal(r_addr internal_addr);
  task<> unlock_node(const ChimeNodeLock &lock);
  task<> write_leaf_entry_and_unlock(r_addr leaf_addr, uint32_t idx,
                                     const ChimeRemoteLeafEntry &entry,
                                     ChimeValock old_lock);
  task<ChimeLeafReadResult> find_leaf(mart::Key key, bool include_lock);
  task<std::optional<mart::OwnedBytes>> search(mart::Key key);
  task<std::vector<mart::KVPair>> scan(mart::Key start, size_t count);
  task<std::vector<mart::KVPair>> range_scan(mart::Key from, mart::Key to,
                                             size_t limit);
  // Quiescent post-phase audit. It walks only pages reachable from the root
  // and de-duplicates all out-of-place record pointers referenced by entries
  // or fences. Run outside benchmark timing.
  task<ChimeRdmaStructureStats> audit_structure();
  task<std::vector<mart::KVPair>>
  range_scan_with_exact_probe_keys(mart::Key from, mart::Key to, size_t limit,
                                   std::vector<mart::OwnedBytes> probe_keys);

private:
  task<std::optional<mart::OwnedBytes>>
  search_direct_leaf_slot_cache(mart::Key key);
  task<std::optional<mart::OwnedBytes>>
  search_common_slot_snapshot_cache(mart::Key key);
  task<std::optional<mart::OwnedBytes>>
  search_common_slot_snapshot_same_mn(
      mart::Key key, const ChimeLastLevelSlotSnapshotAdapter::Hit& hit,
      const ChimeLastLevelSlotSnapshotAdapter::Decoded& decoded,
      const ChimeVersionedSegmentPlan& segment_plan);
  task<ChimeLeafMutationResult> put_uncombined(mart::Key key,
                                                mart::Value value);
  task<> rdma_read(r_addr addr, void *buffer, uint32_t bytes,
                   bool use_back = false,
                   ChimeReadBytesPurpose purpose = ChimeReadBytesPurpose::Other);
  task<> rdma_write(r_addr addr, void *buffer, uint32_t bytes,
                    bool use_back = false);
  task<bool> rdma_cas(r_addr addr, uint64_t &expected, uint64_t desired,
                      bool use_back = false);
  task<bool> rdma_masked_cas(r_addr addr, uint64_t &expected,
                             uint64_t desired, uint64_t mask,
                             bool use_back = false);
  task<> rdma_fetch_add(r_addr addr, uint64_t &observed, uint64_t add,
                        bool use_back = false);
  task<> rdma_doorbell_read(std::vector<SingleRead> &reads,
                            bool count_dependent_stage = true,
                            ChimeReadBytesPurpose purpose = ChimeReadBytesPurpose::Other);
  task<> rdma_doorbell_write(std::vector<SingleWrite> &writes);
  task<ChimeLeafMutationResult>
  split_root_leaf_and_insert(mart::Key key,
                             const ChimePreparedLeafPayload &prepared);
  task<ChimeLeafMutationResult>
  split_leaf_and_insert_parent_without_internal_split(mart::Key key,
      const ChimePreparedLeafPayload &prepared);
  task<ChimeInternalMutationResult>
  replace_terminal_child(mart::Key route_key, r_addr expected_old_terminal,
                         r_addr replacement_terminal);
  task<ChimeInternalMutationResult>
  split_internal_and_insert(r_addr internal_addr,
                            ChimeRemoteKeyRef separator,
                            r_addr child_addr,
                            ChimeInternalSameKeyPolicy same_key_policy =
                                ChimeInternalSameKeyPolicy::NativeOverwrite);
  task<ChimeInternalMutationResult>
  split_internal_without_insert(r_addr internal_addr);
  task<ChimeInternalMutationResult>
  insert_internal_from_root(ChimeRemoteKeyRef separator, r_addr child_addr,
                            uint16_t target_level,
                            ChimeInternalSameKeyPolicy same_key_policy =
                                ChimeInternalSameKeyPolicy::NativeOverwrite);
  task<ChimeTerminalOwnershipAudit> audit_prepared_terminal_ownership(
      const ChimePreparedTerminalReplacement &prepared);
  task<ChimeNodeLock> lock_node(r_addr node_addr, bool is_leaf);
  task<> write_leaf_page_while_locked(r_addr leaf_addr,
                                      const ChimeRemoteLeafPage &page,
                                      ChimeValock new_lock);
  task<> write_leaf_page_and_unlock(r_addr leaf_addr,
                                    const ChimeRemoteLeafPage &page,
                                    ChimeValock new_lock);
  task<> write_internal_page_and_unlock(r_addr internal_addr,
                                        const ChimeRemoteInternalPage &page,
                                        ChimeValock new_lock);
  task<std::optional<r_addr>>
  cache_internal_page(r_addr internal_addr, const ChimeRemoteInternalPage &page,
                      uint16_t root_level, mart::Key route_key);
  task<> doorbell_read_by_mem_id(std::vector<SingleRead> reads);
  task<std::vector<ChimeRemoteRecordView>>
  read_records_batch(
      std::vector<mart::KVRecordPointer> pointers,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::Other);
  task<std::vector<ChimeRemoteRecordView>> read_records_batch_mixed(
      std::vector<mart::KVRecordPointer> pointers,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<std::vector<ChimeRemoteRecordView>> read_records_batch_impl(
      std::vector<mart::KVRecordPointer> pointers,
      ChimeRecordReadPurpose uniform_purpose,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<std::vector<std::optional<mart::OwnedBytes>>>
  read_record_keys_batch(
      std::vector<mart::KVRecordPointer> pointers,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::Other);
  task<std::vector<std::optional<mart::OwnedBytes>>>
  read_record_keys_batch_mixed(
      std::vector<mart::KVRecordPointer> pointers,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<std::vector<std::optional<mart::OwnedBytes>>>
  read_record_keys_batch_impl(
      std::vector<mart::KVRecordPointer> pointers,
      ChimeRecordReadPurpose uniform_purpose,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<ChimeBorrowedKeyBatch> read_record_key_views_batch_impl(
      std::vector<mart::KVRecordPointer> pointers,
      ChimeRecordReadPurpose uniform_purpose,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<std::optional<mart::OwnedBytes>>
  read_record_key(
      mart::KVRecordPointer pointer,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::Other);
  task<std::optional<mart::OwnedBytes>>
  read_key_ref(const ChimeRemoteKeyRef &ref,
               ChimeRecordReadPurpose purpose =
                   ChimeRecordReadPurpose::Other);
  task<std::vector<std::optional<mart::OwnedBytes>>>
  read_key_refs_batch(
      std::vector<ChimeRemoteKeyRef> refs,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::BatchedKey);
  task<std::vector<std::optional<mart::OwnedBytes>>>
  read_key_refs_batch_mixed(
      std::vector<ChimeRemoteKeyRef> refs,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<std::vector<std::optional<mart::OwnedBytes>>>
  read_key_refs_batch_impl(
      std::vector<ChimeRemoteKeyRef> refs,
      ChimeRecordReadPurpose uniform_purpose,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<ChimeBorrowedKeyBatch> read_key_ref_views_batch(
      std::vector<ChimeRemoteKeyRef> refs,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::BatchedKey);
  task<ChimeBorrowedKeyBatch> read_key_ref_views_batch_mixed(
      std::vector<ChimeRemoteKeyRef> refs,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<ChimeBorrowedKeyBatch> read_key_ref_views_batch_impl(
      std::vector<ChimeRemoteKeyRef> refs,
      ChimeRecordReadPurpose uniform_purpose,
      std::vector<ChimeRecordReadPurpose> purposes);
  task<std::optional<mart::OwnedBytes>>
  read_leaf_entry_key(
      const ChimeRemoteLeafEntry &entry,
      ChimeRecordReadPurpose purpose = ChimeRecordReadPurpose::Other);
  task<std::optional<mart::KVPair>>
  read_leaf_entry_kv(const ChimeRemoteLeafEntry &entry);
  bool leaf_hash_may_match(const ChimeRemoteLeafEntry &entry,
                           uint64_t key_hash) noexcept;
  void record_full_record_reads(ChimeRecordReadPurpose purpose,
                                uint64_t count = 1) noexcept;
  task<bool> key_in_leaf_fence(const ChimeRemoteLeafPage &page,
                               mart::Key key);
  task<ChimeLeafProbeResult>
  probe_leaf_fence_and_candidates(r_addr leaf_addr,
                                  const ChimeRemoteLeafPage &page,
                                  mart::Key key);
  task<std::optional<mart::OwnedBytes>>
  search_leaf_entry_from_cache(mart::Key key,
                               ChimeRdmaTreeCacheHit *leaf_hint = nullptr);
  task<std::optional<ChimeRemoteLeafPage>>
  read_leaf_entry_segments(r_addr leaf_addr,
                           const ChimeVersionedSegmentPlan &plan);
  task<std::optional<ChimeRemoteLeafPage>>
  read_leaf_entry_segments(r_addr leaf_addr,
                           std::vector<ChimeVersionedSegment> segments);
  task<std::vector<mart::KVPair>>
  range_scan_impl(mart::Key from, mart::Key to, size_t limit,
                  std::vector<mart::OwnedBytes> exact_probe_keys,
                  bool probes_cover_range);
  task<std::vector<mart::KVPair>> range_scan_from_leaf_chain(mart::Key from,
                                                             mart::Key to,
                                                             size_t limit);
  task<std::optional<uint32_t>> find_leaf_slot(r_addr leaf_addr,
                                               const ChimeRemoteLeafPage &page,
                                               mart::Key key,
                                               bool consult_idx_cache = true);
  task<uint32_t> leaf_max_key_idx(const ChimeRemoteLeafPage &page);
  task<std::optional<bool>> key_exceeds_locked_leaf_max(
      r_addr leaf_addr, const ChimeRemoteLeafPage &partial_page,
      ChimeValock lock, mart::Key key);
  void debug_put_stage(std::string_view stage, mart::Key key,
                       uint64_t retry = UINT64_MAX);
  task<> write_leaf_segment_and_unlock(r_addr leaf_addr,
                                       const ChimeRemoteLeafPage &page,
                                       uint32_t start_idx,
                                       uint32_t entry_count,
                                       ChimeValock new_lock);
  task<> advance_barrier();
  task<> enter_ticket_barrier();
  task<> leave_ticket_barrier();
  task<> wait_barrier_at_least(uint64_t expected);
  task<> wait_barrier_value(uint64_t expected);
  task<> check_coordination_failure(const char *waiting_for,
                                    uint64_t *failure_epoch,
                                    uint64_t *failure_info);
  task<> yield_backoff(uint64_t retry_count);
  task<> yield_lock_retry(uint64_t retry_count);

  ChimeRdmaClientId id_;
  rdma_client *worker_ = nullptr;
  rdma_ctx *ctx_ = nullptr;
  BufferAlloc *buffer_alloc_ = nullptr;
  RAlloc *remote_alloc_ = nullptr;
  RAlloc *record_alloc_ = nullptr;
  ChimeRemotePageAllocator page_allocator_;
  ChimeRdmaOptions options_;
  std::unique_ptr<ChimeRdmaTreeCache> owned_tree_cache_;
  std::unique_ptr<ChimeRdmaIdxCache> owned_idx_cache_;
  ChimeRdmaTreeCache &tree_cache_;
  ChimeRdmaIdxCache &idx_cache_;
  ChimeRdmaDirectLeafSlotCache *direct_leaf_slot_cache_ = nullptr;
  dmindex::cache::LastLevelSlotSnapshotCache *common_slot_cache_ = nullptr;
  ChimeLocalKeyLockTable *local_key_locks_ = nullptr;
  ChimeRdmaRuntimeStats runtime_stats_;
  ChimeInvalidReferenceRecorder invalid_reference_recorder_;
  std::optional<ChimeWeakCursor> weak_terminal_cursor_;
  std::optional<ChimeTerminalCursor> terminal_cursor_;
  ChimeRdmaStageSink *stage_sink_ = nullptr;
  ChimeLockOwnershipSink *lock_ownership_sink_ = nullptr;
  uint64_t barrier_epoch_ = 0;
  std::atomic<mart_rdma::CoordinationStage> coordination_stage_{
      mart_rdma::CoordinationStage::Initialize};
};

} // namespace chime_index
