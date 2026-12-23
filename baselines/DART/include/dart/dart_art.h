#pragma once

#include "dart/dart_client.h"
#include "dart/dart_local_key_lock.h"
#include "dart/dart_rdma_ctx.h"
#include "dart/dart_skip_table.h"
#include "dart/dart_types.h"

#include "aiordma_common.h"
#include "storage/index_kv.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace index_bench {
namespace dart {

inline constexpr size_t kDartGrowTransitionCount = 6;
// Exact nanoseconds below 64ns, then eight sub-buckets per power-of-two
// interval. This gives <=12.5% quantization without retaining samples.
inline constexpr size_t kDartGrowLatencyBucketCount = 528;

// For variable-length byte span. We use std::span<const uint8_t> for key/value.
using ByteSpan = std::span<const uint8_t>;

const char* dart_last_insert_fail_reason();

enum class SearchLocalResult {
  Found,
  NotFoundWithNone, // empty slot available
  NotFoundWithFull, // node full, need upgrade
};

enum class UncompactResult {
  SameKey,
  DifferentKey,
  Error,
};

enum class DiffResult {
  HeadDiff,
  InnerDiff,
  Error,
};

class DartTree;

struct DartIndexCacheRecord {
  uint64_t prefix_tag = 0;
  uint64_t child_slot_fptr = 0;
  uint64_t child_slot_raw = 0;
  uint64_t owner_node_raw = 0;
  uint64_t cache_state = 0;
  // Radix cache slots are never reclaimed while the cache is live.  The local
  // handle plus cache_state generation lets invalidate() remove exactly the
  // entry returned by this lookup without reconstructing its prefix path.
  uintptr_t cache_handle = 0;
  uint8_t depth = 0;

  [[nodiscard]] DartSlotData child_slot() const noexcept {
    return DartSlotData(child_slot_raw);
  }
  [[nodiscard]] DartSlotData owner_node() const noexcept {
    return DartSlotData(owner_node_raw);
  }
};

// One logical cache lookup can inspect several direct-map prefix slots or walk
// several local radix nodes.  Keep those physical probes separate from the
// legacy index_cache_probes counter, which counts find() calls only.
struct DartIndexCacheLookupMetrics {
  uint64_t prefix_hashes = 0;
  uint64_t direct_slot_checks = 0;
  uint64_t direct_fallback_steps = 0;
  uint64_t radix_nodes = 0;
  uint64_t radix_edges = 0;
  uint64_t radix_partial_bytes = 0;
};

enum class DartSearchResult {
  Found,
  NotFound,
  StaleLeaf,
  StaleNode,
};

struct DartTreeStats {
  // Diagnostic logical Scan-frontier outcomes; not candidate hit counts.
  uint64_t scan_frontier_lookups = 0;
  uint64_t scan_frontier_nonempty = 0;
  uint64_t scan_frontier_full_successes = 0;
  uint64_t scan_frontier_exhausted = 0;
  uint64_t scan_exact_leaf_probes = 0;
  uint64_t scan_exact_leaf_hits = 0;
  uint64_t scan_exact_leaf_used = 0;
  uint64_t index_cache_probes = 0;
  uint64_t index_cache_candidates = 0;
  uint64_t index_cache_hits = 0;
  uint64_t index_cache_leaf_hits = 0;
  uint64_t index_cache_internal_hits = 0;
  uint64_t index_cache_misses = 0;
  uint64_t index_cache_stale = 0;
  uint64_t index_cache_records = 0;
  uint64_t index_cache_invalidations = 0;
  uint64_t index_cache_prefix_hashes = 0;
  uint64_t index_cache_direct_slot_checks = 0;
  uint64_t index_cache_direct_fallback_steps = 0;
  uint64_t index_cache_radix_nodes = 0;
  uint64_t index_cache_radix_edges = 0;
  uint64_t index_cache_radix_partial_bytes = 0;
  // Depth is the escaped routing-key depth carried by the selected cache
  // record.  The histogram distinguishes "one logical lookup" from how far
  // that lookup actually skips down the remote ART.
  std::array<uint64_t, 256> index_cache_hit_depth_hist{};
  uint64_t exact_slot_cache_prefix_hashes = 0;
  uint64_t exact_slot_cache_direct_slot_checks = 0;
  uint64_t exact_slot_probes = 0;
  uint64_t exact_slot_hits = 0;
  uint64_t exact_slot_misses = 0;
  uint64_t exact_slot_stale = 0;
  uint64_t exact_slot_updates = 0;
  uint64_t exact_slot_publish_races = 0;
  // A prepared immutable replacement survives a lost same-key slot CAS. A
  // Leaf -> Leaf transition at one ART slot is necessarily an exact update, so
  // the writer retries against that observed value without another allocation.
  uint64_t exact_update_rebase_attempts = 0;
  uint64_t exact_update_rebase_successes = 0;
  uint64_t exact_update_rebase_aborts = 0;
  uint64_t exact_slot_lookup_calls = 0;
  uint64_t exact_slot_lookup_ns = 0;
  uint64_t exact_slot_hit_lookup_ns = 0;
  uint64_t exact_slot_miss_lookup_ns = 0;
  uint64_t skip_table_probes = 0;
  uint64_t skip_table_hits = 0;
  uint64_t skip_table_misses = 0;
  uint64_t start_from_index_cache = 0;
  uint64_t start_from_skip_table = 0;
  uint64_t start_from_root = 0;
  uint64_t fallback_to_root = 0;
  uint64_t cached_start_retries = 0;
  uint64_t cached_ancestor_retries = 0;
  uint64_t cached_start_grow_attempts = 0;
  uint64_t cached_retry_lock_contention = 0;
  uint64_t cached_retry_empty_slot_races = 0;
  uint64_t cached_retry_leaf_races = 0;
  uint64_t cached_retry_found_leaf_stale = 0;
  uint64_t cached_retry_cas_replace_leaf = 0;
  uint64_t cached_retry_structural_races = 0;
  uint64_t cached_leaf_validations = 0;
  uint64_t cached_leaf_slot_changes = 0;
  uint64_t cached_leaf_owner_invalid = 0;
  uint64_t cached_leaf_oversized = 0;
  uint64_t local_key_lock_acquires = 0;
  uint64_t local_key_lock_waits = 0;
  uint64_t local_key_lock_wait_yields = 0;
  uint64_t local_key_lock_publishers = 0;
  uint64_t local_key_lock_combined = 0;
  uint64_t local_key_lock_hash_conflicts = 0;
  uint64_t index_cache_lookup_calls = 0;
  uint64_t index_cache_lookup_ns = 0;
  uint64_t index_cache_hit_lookup_ns = 0;
  uint64_t index_cache_miss_lookup_ns = 0;
  // Scan-specific leaf materialization counters. A logical record normally
  // needs one probe WQE when its parent slot carries a usable length hint.
  // tail_wqes identifies records whose encoded hint was absent or too small.
  uint64_t scan_leaf_logical_records = 0;
  uint64_t scan_leaf_probe_wqes = 0;
  uint64_t scan_leaf_tail_wqes = 0;
  uint64_t scan_representative_leaf_records = 0;

  // ART grow is a remote node replacement in DART. Transition index 0 is the
  // Node4 ablation's 4->8 grow, followed by 8->16 ... 128->256.
  std::array<uint64_t, kDartGrowTransitionCount> grow_attempts{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_successes{};
  uint64_t grow_rdma_reads = 0;
  uint64_t grow_rdma_read_bytes = 0;
  uint64_t grow_rdma_writes = 0;
  uint64_t grow_rdma_write_bytes = 0;
  uint64_t grow_rdma_cas = 0;
  uint64_t grow_entry_freeze_cas = 0;
  uint64_t grow_entry_freeze_cas_fail = 0;
  uint64_t grow_entry_thaw_cas = 0;
  uint64_t grow_entry_thaw_cas_fail = 0;
  std::array<uint64_t, kDartGrowTransitionCount> grow_attempt_rdma_reads{};
  std::array<uint64_t, kDartGrowTransitionCount>
      grow_attempt_rdma_read_bytes{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_attempt_rdma_writes{};
  std::array<uint64_t, kDartGrowTransitionCount>
      grow_attempt_rdma_write_bytes{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_attempt_rdma_cas{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_attempt_rdma_cas_fail{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_lock_contentions{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_stale_retries{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_publish_failures{};
  std::array<uint64_t, kDartGrowTransitionCount> grow_allocation_failures{};
  std::array<uint64_t, kDartGrowTransitionCount>
      grow_redistribution_failures{};
  std::array<std::array<uint64_t, kDartGrowLatencyBucketCount>,
             kDartGrowTransitionCount>
      grow_success_latency_hist{};
  std::array<std::array<uint64_t, kDartGrowLatencyBucketCount>,
             kDartGrowTransitionCount>
      grow_failure_latency_hist{};
  // Structural branching is deliberately reported separately from node-type
  // grow.  Decimal YCSB keys may create many branches while never requiring a
  // Node16->Node32 transition.
  uint64_t leaf_collision_splits = 0;
  // A cached overwrite can replace the leaf slot while a collision split is
  // preparing its unpublished Node8 chain.  Once the split owns the parent
  // node, it can rebase the old branch onto the newer leaf record instead of
  // discarding the complete split plan and restarting from the root.
  uint64_t leaf_split_rebase_attempts = 0;
  uint64_t leaf_split_rebase_successes = 0;
  uint64_t leaf_split_rebase_aborts = 0;
  uint64_t compressed_prefix_splits = 0;
  uint64_t express_record_calls = 0;
  uint64_t express_record_attempts = 0;
  uint64_t express_record_successes = 0;
  uint64_t express_record_failures = 0;
};

// CN-local cache whose benchmark budget counts only cached remote-entry
// content, matching SMART's SmartRadixCacheEntry::content_size() convention.
// The local direct-map tag/state array is lookup metadata and is reported
// separately through allocated_bytes(); it does not consume the benchmark
// content budget. In the default hybrid mode, half of the configured content
// bytes hold exact internal-slot hints and half hold internal-node prefix hints.
// Exact-only and prefix-only give the full budget to one direct-map table. The
// Radix mode gives the full budget to internal hints and replaces only their
// flat hash directory with a compressed local radix tree.
//
// An exact entry
// records both the cached child slot and the internal node that owns that slot.
// Exact-leaf overwrite validates this relationship through the owner-node lock,
// leaf backlink claim and final slot CAS. Internal entries use the same owner
// metadata so a cached node can grow through its current parent instead of
// restarting at the root merely to recover ancestry.
//
// Each logical cache entry is charged 16 bytes: the remote slot address and its
// 8-byte DartSlotData value. A concrete direct-map directory slot is 32 bytes
// after adding tag/generation/publication metadata. Radix structural allocation
// is likewise reported separately through allocated_bytes(). One internal hint
// is shared by every key below that prefix.
class DartIndexCache {
 public:
  explicit DartIndexCache(uint64_t capacity_bytes = 0,
                          bool exact_only = false,
                          bool prefix_only = false,
                          bool radix = false);
  ~DartIndexCache();

  DartIndexCache(const DartIndexCache&) = delete;
  DartIndexCache& operator=(const DartIndexCache&) = delete;

  void reset(uint64_t capacity_bytes, bool exact_only = false,
             bool prefix_only = false, bool radix = false);
  void clear();
  [[nodiscard]] bool enabled() const noexcept;
  [[nodiscard]] bool accepts(DartNodeType type) const noexcept;
  [[nodiscard]] bool radix_mode() const noexcept { return radix_mode_; }

  void record(ByteSpan key, uint32_t depth, uint64_t child_slot_fptr,
              DartSlotData child_slot,
              DartSlotData owner_node = DartSlotData{}) noexcept;
  [[nodiscard]] bool find(ByteSpan key, DartIndexCacheRecord& out,
                          bool internal_only = false,
                          DartIndexCacheLookupMetrics* metrics = nullptr,
                          uint32_t max_depth =
                              std::numeric_limits<uint32_t>::max()) const
      noexcept;
  [[nodiscard]] bool find_exact_slot(ByteSpan key,
                                     DartIndexCacheRecord& out,
                                     DartIndexCacheLookupMetrics* metrics =
                                         nullptr) const noexcept;
  // Return nested internal-prefix candidates from deepest to shallowest.
  // A range scan may try each candidate independently and discard partial
  // results before widening to the next candidate or the root.  This is not
  // the old Radix survivor API: candidates are validated Direct-cache hints
  // on the start-key path and are never merged without a restart.
  [[nodiscard]] bool find_scan_frontier(
      ByteSpan key, uint32_t max_depth, size_t max_candidates,
      std::vector<DartIndexCacheRecord>& out,
      DartIndexCacheLookupMetrics* metrics = nullptr) const noexcept;
  void invalidate(uint64_t prefix_tag, uint8_t depth,
                  DartNodeType type) noexcept;
  void invalidate(const DartIndexCacheRecord& record) noexcept;
  [[nodiscard]] uint64_t capacity_bytes() const noexcept;
  [[nodiscard]] uint64_t allocated_bytes() const noexcept;
  [[nodiscard]] uint64_t exact_capacity_bytes() const noexcept;
  [[nodiscard]] uint64_t internal_capacity_bytes() const noexcept;
  [[nodiscard]] uint64_t used_bytes() const noexcept;
  [[nodiscard]] uint64_t valid_entries() const noexcept;

 private:
  struct Slot {
    std::atomic<uint64_t> tag{0};
    std::atomic<uint64_t> child_slot_fptr{0};
    std::atomic<uint64_t> child_slot_raw{0};
    // Low 8 bits store depth. Every entry additionally packs the owner node's
    // slot index (8 bits) and node type (3 bits). The concrete slot fptr plus
    // these 11 bits reconstruct the owner header without another 8B cache field.
    // High bits retain an ABA-safe generation and writer marker.
    std::atomic<uint64_t> state{0};
  };
  static_assert(sizeof(Slot) == 32,
                "DART cache entry must remain within its original budget");

  [[nodiscard]] static uint64_t prefix_tag(ByteSpan key,
                                           uint32_t depth) noexcept;
  static uint32_t build_prefix_tags(
      ByteSpan key, std::array<uint64_t, 256>& tags) noexcept;
  [[nodiscard]] static size_t slot_index(uint64_t tag, uint8_t depth,
                                         size_t slot_count) noexcept;
  [[nodiscard]] std::vector<Slot>& slots_for(DartNodeType type) noexcept;
  [[nodiscard]] const std::vector<Slot>& slots_for(
      DartNodeType type) const noexcept;
  [[nodiscard]] bool find_in(ByteSpan key, DartNodeType type,
                             DartIndexCacheRecord& out,
                             DartIndexCacheLookupMetrics* metrics,
                             uint32_t max_depth) const
      noexcept;

  struct RadixImpl;

  static constexpr uint64_t kEmptyTag = 0;
  static constexpr uint64_t kDepthMask = 0xff;
  static constexpr uint64_t kOwnerSlotShift = 8;
  static constexpr uint64_t kOwnerSlotMask = uint64_t{0xff} << kOwnerSlotShift;
  static constexpr uint64_t kOwnerTypeShift = 16;
  static constexpr uint64_t kOwnerTypeMask = uint64_t{0x7} << kOwnerTypeShift;
  static constexpr uint64_t kMetadataMask =
      kDepthMask | kOwnerSlotMask | kOwnerTypeMask;
  static constexpr uint64_t kBusyState = uint64_t{1} << 63;
  static constexpr uint64_t kVersionIncrement = uint64_t{1} << 19;
  static constexpr uint64_t kVersionMask = ~(kBusyState | kMetadataMask);
  // The remote address of a parent slot plus its cached 8-byte slot value.
  // Leaf entries cache the exact leaf-bearing slot; internal entries cache an
  // internal child slot selected by the longest matching routing prefix.
  // tag/state and empty direct-map slots are local lookup-index metadata.
  static constexpr uint64_t kEntryContentBytes = sizeof(uint64_t) * 2;
  std::vector<Slot> leaf_slots_;
  std::vector<Slot> internal_slots_;
  std::atomic<uint64_t> valid_entries_{0};
  uint64_t radix_capacity_bytes_ = 0;
  bool radix_mode_ = false;
  std::unique_ptr<RadixImpl> radix_;
};

// ART node traversal handle. Does not own remote memory; it only holds
// metadata and issues RDMA operations through the coroutine's DartClient.
class DartNode {
 public:
  DartNode(DartTree* tree, DartNodeType type, uint64_t fptr, uint32_t now_pos,
           uint32_t leaf_probe_bytes = 0,
           uint64_t expected_leaf_owner_slot_fptr = 0,
           bool strict_leaf_owner = false,
           bool validate_internal_liveness = false,
           uint64_t expected_leaf_slot_raw = 0,
           DartNodeType expected_leaf_owner_node_type = DartNodeType::None,
           uint64_t expected_leaf_owner_node_fptr = 0)
      : tree_(tree),
        fptr_(fptr),
        expected_leaf_owner_slot_fptr_(expected_leaf_owner_slot_fptr),
        expected_leaf_slot_raw_(expected_leaf_slot_raw),
        expected_leaf_owner_node_fptr_(expected_leaf_owner_node_fptr),
        now_pos_(now_pos),
        leaf_probe_bytes_(leaf_probe_bytes),
        type_(type),
        expected_leaf_owner_node_type_(expected_leaf_owner_node_type),
        strict_leaf_owner_(strict_leaf_owner),
        validate_internal_liveness_(validate_internal_liveness) {}

  // Coroutine-based RDMA operations.
  task<DartSearchResult> search(DartClient& client, ByteSpan key);
  task<bool> insert(DartClient& client, ByteSpan key, ByteSpan value,
                    uint64_t parent_slot_fptr);
  task<bool> update(DartClient& client, ByteSpan key, ByteSpan value,
                    uint64_t parent_slot_fptr);
  // Find the leftmost/rightmost leaf in the subtree rooted at this node.
  // Used to maintain leaf sibling links during insert/split.
  task<bool> find_leftmost_leaf(DartClient& client, uint64_t& out_leaf_fptr,
                                uint32_t* out_probe_bytes = nullptr);
  task<bool> find_rightmost_leaf(DartClient& client, uint64_t& out_leaf_fptr);

  // Search for the leaf that exactly matches key, returning its fptr.
  task<bool> search_leaf(DartClient& client, ByteSpan key,
                         uint64_t& out_leaf_fptr);

  // DFS to find the first leaf with key >= start_key (used when exact
  // match does not exist or when resuming after a chain gap).
  task<bool> scan_find_first(DartClient& client, ByteSpan start_key,
                             uint64_t& out_leaf_fptr);

  // Ordered DFS implementing lower_bound(start_key) followed by at most limit
  // records.  check_lower says whether this subtree still touches the lower
  // boundary; once a parent proves it is strictly greater, descendants need no
  // further start-key filtering.
  task<> scan_collect(DartClient& client, ByteSpan start_key,
                      std::vector<KVPair>& result, size_t limit,
                      bool check_lower, bool validate_current = false,
                      bool* cached_start_stale = nullptr);

  task<bool> matches_scan_prefix(DartClient& client, ByteSpan key);

  // Basic accessors
  [[nodiscard]] DartTree* tree() const noexcept { return tree_; }
  [[nodiscard]] DartNodeType type() const noexcept { return type_; }
  [[nodiscard]] uint64_t fptr() const noexcept { return fptr_; }
  [[nodiscard]] uint32_t now_pos() const noexcept { return now_pos_; }

  [[nodiscard]] uint32_t slot_count() const { return type_to_slot_count(type_); }

 private:
  friend class DartTree;

  DartTree* tree_;      // 8 bytes
  uint64_t fptr_;       // 8 bytes
  uint64_t expected_leaf_owner_slot_fptr_; // cache backlink validation
  uint64_t expected_leaf_slot_raw_; // cached slot value read after the leaf
  uint64_t expected_leaf_owner_node_fptr_; // liveness word after the slot
  uint32_t now_pos_;    // 4 bytes
  uint32_t leaf_probe_bytes_; // exact/upper-bound first read for leaf records
  DartNodeType type_;   // 4 bytes
  DartNodeType expected_leaf_owner_node_type_;
  bool strict_leaf_owner_; // only true for a direct cached leaf start
  bool validate_internal_liveness_; // true for a cached internal start

  // Low-level RDMA helpers (issue one request each).
  task<> read_bucket(DartClient& client, uint8_t key_byte,
                     uint32_t& bucket_index);
  task<bool> read_cached_bucket(DartClient& client, uint8_t key_byte,
                                uint32_t& bucket_index);
  task<> read_node_full(DartClient& client);
  task<bool> read_cached_node_full(DartClient& client);
  task<bool> is_internal_node_readable(DartClient& client) const;
  task<> write_internal_node(DartClient& client, uint64_t fptr,
                             DartNodeType type, const DartSlotData* slots);
  task<> write_at_fptr(DartClient& client, uint64_t fptr, uint32_t size,
                       DartRdmaPurpose purpose = DartRdmaPurpose::Other);
  task<bool> cas_slot(DartClient& client, uint64_t slot_fptr,
                      DartSlotData old_slot, DartSlotData new_slot);

  // Local interpretation after RDMA read into client.local_buf().
  SearchLocalResult search_local(DartClient& client, ByteSpan key,
                                 DartSlotData& out_slot,
                                 uint32_t& out_slot_num,
                                 uint32_t& out_none_index);
  UncompactResult uncompact_till_leaf(
      ByteSpan try_key,
      std::vector<DartSlotData>& slot_status,
      std::vector<uint32_t>& total_pos_status,
      std::vector<uint64_t>& parent_slot_fptr_status,
      std::vector<uint8_t>& real_key);
  DiffResult get_diff_node(
      ByteSpan try_key,
      const std::vector<DartSlotData>& slot_status,
      const std::vector<uint32_t>& total_pos_status,
      ByteSpan real_key,
      uint32_t& get_index, uint32_t& get_same_len, uint32_t& not_same_pos);
  task<> rebuild_express_entries(DartClient& client,
                                 std::vector<uint8_t>& routing_prefix,
                                 uint64_t& visited_inner,
                                 uint64_t& inserted_entries,
                                 uint32_t parent_depth);
  task<bool> insert_impl(DartClient& client, ByteSpan key, ByteSpan value,
                         uint64_t parent_slot_fptr,
                         bool from_cached_path,
                         DartNodeType parent_node_type = DartNodeType::None,
                         uint64_t parent_node_fptr = 0);
};

struct DartStartPoint {
  DartNode node;
  uint64_t parent_slot_fptr = 0;
  bool from_index_cache = false;
  bool from_skip_table = false;
  uint64_t cache_prefix_tag = 0;
  uint8_t cache_depth = 0;
  DartNodeType cache_type = DartNodeType::None;
  DartNodeType parent_node_type = DartNodeType::None;
  uint64_t parent_node_fptr = 0;
  // Preserve the exact cache publication returned by find(). Direct-map
  // entries use tag/state; RadixCache additionally uses cache_handle.
  DartIndexCacheRecord cache_record{};
};

enum class DartExactSlotUpdateResult : uint8_t {
  Miss,
  Updated,
  Retry,
};

struct DartStructureBucketStats {
  std::array<uint64_t, 9> nodes_by_type{};
  std::array<uint64_t, 257> occupancy_hist{};
  uint64_t internal_nodes = 0;
  uint64_t capacity_entries = 0;
  uint64_t occupied_entries = 0;
  uint64_t leaf_entries = 0;
  uint64_t internal_entries = 0;
  uint64_t compressed_edge_bytes = 0;
  uint64_t logical_node_bytes = 0;
  uint64_t allocated_node_bytes = 0;

  void record_node(DartNodeType type, uint16_t capacity, uint16_t occupied,
                   uint16_t leaves, uint16_t internals,
                   uint64_t compressed_bytes);
};

struct DartStructureStats {
  std::array<DartStructureBucketStats, 256> depth{};
  std::array<DartStructureBucketStats, 9> type{};
  DartStructureBucketStats total;
  uint64_t invalid_nodes = 0;
  uint64_t reachable_leaf_record_bytes = 0;
  uint32_t max_depth = 0;
};

enum class DartGrowFailureReason : uint8_t {
  Contention,
  Stale,
  Publish,
  Allocation,
  Redistribution,
};

// ART tree handle per thread. Holds root pointer, remote allocator bounds,
// and per-thread RDMA context used to initialize the allocator offset.
class DartTree {
 public:
  DartTree(DartRdmaCtx* rdma_ctx, uint64_t root_fptr,
           uint64_t alloc_start_fptr, uint64_t alloc_end_fptr,
           uint32_t hash_bucket_size, DartNodeType initial_node_type);

  [[nodiscard]] DartNode get_root();
  // Phase 2: Express Skip Table lookup to obtain an express node.
  // `client` provides the registered local buffer used by skip-table reads.
  [[nodiscard]] task<DartNode> get_root(ByteSpan key, DartClient& client);
  [[nodiscard]] task<DartStartPoint> get_start(ByteSpan key, DartClient& client,
                                               bool internal_cache_only = false,
                                               bool allow_skip_table = true,
                                               uint32_t max_cache_depth =
                                                   std::numeric_limits<uint32_t>::max());

  [[nodiscard]] uint32_t hash_bucket_size() const noexcept { return hash_bucket_size_; }
  [[nodiscard]] DartNodeType initial_node_type() const noexcept {
    return initial_node_type_;
  }

  // Express Skip Table integration.
  void set_skip_table(DartSkipTable* st) noexcept { skip_table_ = st; }
  [[nodiscard]] DartSkipTable* skip_table() const noexcept { return skip_table_; }
  void set_skip_table_lookup_enabled(bool enabled) noexcept {
    skip_table_lookup_enabled_ = enabled;
  }
  void set_skip_table_maintenance_enabled(bool enabled) noexcept {
    skip_table_maintenance_enabled_ = enabled;
  }
  [[nodiscard]] bool skip_table_lookup_enabled() const noexcept {
    return skip_table_lookup_enabled_;
  }
  [[nodiscard]] bool skip_table_maintenance_enabled() const noexcept {
    return skip_table_maintenance_enabled_;
  }
  void set_index_cache(DartIndexCache* cache) noexcept { index_cache_ = cache; }
  [[nodiscard]] bool accepts_index_cache(DartNodeType type) const noexcept {
    return index_cache_ && index_cache_->enabled() && index_cache_->accepts(type);
  }
  void set_local_key_locks(DartLocalKeyLockTable* locks) noexcept {
    local_key_locks_ = locks;
  }
  [[nodiscard]] DartLocalKeyLockTable* local_key_locks() const noexcept {
    return local_key_locks_;
  }
  void set_cache_latency_stats(bool enabled) noexcept {
    cache_latency_stats_ = enabled;
  }
  void set_grow_latency_stats(bool enabled) noexcept {
    grow_latency_stats_ = enabled;
  }
  void set_grow_entry_freeze(bool enabled) noexcept {
    grow_entry_freeze_ = enabled;
  }
  [[nodiscard]] bool grow_entry_freeze_enabled() const noexcept {
    return grow_entry_freeze_;
  }
  void set_slot_mutation_cas(bool enabled) noexcept {
    slot_mutation_cas_ = enabled;
  }
  [[nodiscard]] bool slot_mutation_cas_enabled() const noexcept {
    return slot_mutation_cas_;
  }
  void record_grow_entry_freeze_cas(bool success, bool thaw) noexcept {
    if (thaw) {
      ++stats_.grow_entry_thaw_cas;
      stats_.grow_entry_thaw_cas_fail += !success;
    } else {
      ++stats_.grow_entry_freeze_cas;
      stats_.grow_entry_freeze_cas_fail += !success;
    }
  }
  [[nodiscard]] bool grow_latency_stats_enabled() const noexcept {
    return grow_latency_stats_;
  }
  void record_grow_attempt(DartNodeType from) noexcept;
  void record_cached_start_grow_attempt() noexcept {
    ++stats_.cached_start_grow_attempts;
  }
  void record_grow_success(DartNodeType from,
                           const DartRdmaStats& before) noexcept;
  void record_grow_attempt_result(DartNodeType from,
                                  const DartRdmaStats& before,
                                  bool success, uint64_t latency_ns) noexcept;
  void record_grow_failure(DartNodeType from,
                           DartGrowFailureReason reason) noexcept;
  void record_leaf_collision_split() noexcept {
    ++stats_.leaf_collision_splits;
  }
  void record_leaf_split_rebase_attempt() noexcept {
    ++stats_.leaf_split_rebase_attempts;
  }
  void record_leaf_split_rebase_success() noexcept {
    ++stats_.leaf_split_rebase_successes;
  }
  void record_leaf_split_rebase_abort() noexcept {
    ++stats_.leaf_split_rebase_aborts;
  }
  void record_exact_update_publish_race() noexcept {
    ++stats_.exact_slot_publish_races;
  }
  void record_exact_update_rebase_attempt() noexcept {
    ++stats_.exact_update_rebase_attempts;
  }
  void record_exact_update_rebase_success() noexcept {
    ++stats_.exact_update_rebase_successes;
  }
  void record_exact_update_rebase_abort() noexcept {
    ++stats_.exact_update_rebase_aborts;
  }
  void record_compressed_prefix_split() noexcept {
    ++stats_.compressed_prefix_splits;
  }
  void record_cached_leaf_validation(bool slot_changed, bool owner_invalid,
                                     bool oversized) noexcept {
    ++stats_.cached_leaf_validations;
    stats_.cached_leaf_slot_changes += slot_changed;
    stats_.cached_leaf_owner_invalid += owner_invalid;
    stats_.cached_leaf_oversized += oversized;
  }
  void record_local_key_lock(bool waited, uint64_t wait_yields,
                             bool should_publish, bool hash_conflict) noexcept {
    ++stats_.local_key_lock_acquires;
    stats_.local_key_lock_waits += waited;
    stats_.local_key_lock_wait_yields += wait_yields;
    stats_.local_key_lock_publishers += should_publish;
    stats_.local_key_lock_combined += !should_publish;
    stats_.local_key_lock_hash_conflicts += hash_conflict;
  }
  void record_scan_leaf_batch(uint64_t logical_records, uint64_t probe_wqes,
                              uint64_t tail_wqes) noexcept {
    stats_.scan_leaf_logical_records += logical_records;
    stats_.scan_leaf_probe_wqes += probe_wqes;
    stats_.scan_leaf_tail_wqes += tail_wqes;
  }
  void record_scan_representative_leaf() noexcept {
    ++stats_.scan_representative_leaf_records;
  }
  void clear_index_cache() noexcept;
  void record_index_cache(ByteSpan key, DartNodeType type, uint64_t fptr,
                          uint32_t depth, uint64_t parent_slot_fptr,
                          DartSlotData parent_slot,
                          DartNodeType owner_node_type = DartNodeType::None,
                          uint64_t owner_node_fptr = 0) noexcept;
  [[nodiscard]] DartTreeStats stats() const noexcept { return stats_; }
  void reset_stats() noexcept { stats_ = {}; }
  [[nodiscard]] task<> record_express(ByteSpan key, DartNodeType type,
                                      uint64_t fptr, uint32_t depth,
                                      DartClient& client);

  // Express entries are only useful if they skip at least this many bytes.
  static constexpr uint32_t kSkipMinDepth = 1;
  static constexpr uint32_t kIndexCacheMinDepth = 1;
  [[nodiscard]] bool is_root_node(DartNodeType type,
                                  uint64_t fptr) const noexcept {
    return type == DartNodeType::Node256 && fptr == root_fptr_;
  }

  // Entry points used by DartIndex.  The coroutine uses the supplied
  // per-coroutine client for its local buffer and RDMA context.
  task<bool> search(DartClient& client, ByteSpan key);
  task<bool> insert(DartClient& client, ByteSpan key, ByteSpan value);
  task<bool> update(DartClient& client, ByteSpan key, ByteSpan value);
  task<bool> scan(DartClient& client, ByteSpan start_key,
                  std::vector<KVPair>& result_vec, size_t limit);
  void configure_scan_start_trial(uint32_t suffix_bytes, bool sample_widths) noexcept {
    scan_suffix_bytes_ = suffix_bytes;
    scan_sample_widths_ = sample_widths;
    scan_slot_widths_ = {};
  }
  void record_scan_slot_read(DartNodeType type, bool cached_start) noexcept;
  const std::array<std::array<uint64_t, 7>, 2>& scan_slot_widths() const noexcept {
    return scan_slot_widths_;
  }
  task<> rebuild_skip_table(DartClient& client);
  // Quiescent, post-phase audit of reachable ART pages. Leaves are counted
  // from parent slots, so this does not read full KV records or affect the
  // timed benchmark phase.
  task<DartStructureStats> audit_structure(DartClient& client);

 private:
  DartRdmaCtx* rdma_ctx_;
  uint64_t root_fptr_;
  uint64_t alloc_start_fptr_;
  uint32_t hash_bucket_size_;
  DartNodeType initial_node_type_;
  DartSkipTable* skip_table_ = nullptr;
  bool skip_table_lookup_enabled_ = true;
  bool skip_table_maintenance_enabled_ = true;
  DartIndexCache* index_cache_ = nullptr;
  DartLocalKeyLockTable* local_key_locks_ = nullptr;
  bool cache_latency_stats_ = false;
  bool grow_latency_stats_ = false;
  // Keep direct DartTree users on the same protocol as DartOptions/runner.
  // Tests that need the earlier locked snapshot explicitly disable it.
  bool grow_entry_freeze_ = true;
  bool slot_mutation_cas_ = true;
  DartTreeStats stats_;
  uint32_t scan_suffix_bytes_ = 0;
  bool scan_sample_widths_ = false;
  std::array<std::array<uint64_t, 7>, 2> scan_slot_widths_{};

  task<DartExactSlotUpdateResult> try_update_cached_slot(
      DartClient& client, ByteSpan key, ByteSpan value);
};

} // namespace dart
} // namespace index_bench
