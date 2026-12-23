#pragma once

#include "aiordma_common.h"
#include "deft/deft_byte_index_cache.h"
#include "deft/deft_last_level_slot_snapshot.h"
#include "deft/deft_byte_page_ops.h"
#include "deft/deft_parent_link_action.h"
#include "deft/deft_parent_edge_proof_cache.h"
#include "deft/deft_record_store.h"
#include "deft/deft_types.h"
#include "storage/index_kv.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace index_bench::deft {

struct DeftByteTreeStats {
  uint64_t leaf_splits = 0;
  uint64_t internal_splits = 0;
  uint64_t root_splits = 0;
  uint64_t leaf_right_link_follows = 0;
  uint64_t internal_right_link_follows = 0;
  uint64_t parent_sibling_follows = 0;
  uint64_t parent_recoveries = 0;
  uint64_t leaf_parent_link_repairs = 0;
  uint64_t internal_parent_link_repairs = 0;
  uint64_t root_cas_recoveries = 0;
  uint64_t parent_owns_child_checks = 0;
  uint64_t parent_owns_child_true = 0;
  uint64_t parent_owns_child_false = 0;
  uint64_t parent_owns_child_no_parent = 0;
  uint64_t parent_left_slot_present = 0;
  uint64_t parent_left_slot_missing = 0;
  uint64_t parent_right_child_published = 0;
  uint64_t parent_right_child_missing = 0;
  uint64_t parent_missing_left_repair_entered = 0;
  uint64_t parent_missing_left_repair_succeeded = 0;
  uint64_t parent_missing_left_repair_failed = 0;
  uint64_t parent_insert_returns = 0;
  uint64_t parent_insert_completion_events = 0;
  uint64_t parent_publication_progress_events = 0;
  uint64_t parent_insert_no_progress_returns = 0;
  uint64_t parent_return_root_created = 0;
  uint64_t parent_return_right_existing_left_present = 0;
  uint64_t parent_return_duplicate_separator = 0;
  uint64_t parent_return_new_separator = 0;
  uint64_t parent_authoritative_scans = 0;
  uint64_t parent_cross_parent_owned_completions = 0;
  uint64_t parent_authoritative_conflicts = 0;
  uint64_t parent_monotonic_tag_mismatches = 0;
  uint64_t parent_paired_root_retries = 0;
  uint64_t exact_update_cas_attempts = 0;
  uint64_t exact_update_cas_successes = 0;
  uint64_t exact_update_cas_failures = 0;
  uint64_t sx_shared_lock_acquires = 0;
  uint64_t sx_exclusive_lock_acquires = 0;
  uint64_t sx_shared_lock_waits = 0;
  uint64_t sx_exclusive_lock_waits = 0;
  uint64_t sx_lock_wait_polls = 0;
  uint64_t point_leaf_partial_batches = 0;
  uint64_t point_leaf_partial_wqes = 0;
  uint64_t point_leaf_partial_bytes = 0;
  uint64_t scan_leaf_pages = 0;
  uint64_t scan_leaf_candidate_records = 0;
  uint64_t leaf_hash_checks = 0;
  uint64_t leaf_hash_rejects = 0;
  uint64_t common_slot_searches = 0;
  uint64_t common_slot_hits = 0;
  uint64_t common_slot_misses = 0;
  uint64_t common_slot_stale = 0;
  uint64_t common_slot_fills = 0;
  uint64_t common_slot_invalidations = 0;
  uint64_t common_slot_speculative_record_reads = 0;
  uint64_t common_slot_same_mn_validations = 0;
  uint64_t common_slot_cross_mn_validations = 0;
  uint64_t common_slot_validation_wqes = 0;
  uint64_t common_slot_validation_bytes = 0;
  uint64_t common_slot_same_mn_combined_attempts = 0;
  uint64_t common_slot_same_mn_combined_hits = 0;
  uint64_t common_slot_same_mn_combined_fallbacks = 0;
  uint64_t common_slot_same_mn_combined_wqes = 0;
  uint64_t common_slot_same_mn_combined_bytes = 0;
};

struct DeftByteStructureStats {
  std::array<uint64_t, kLeafCardinality + 1> leaf_occupancy_hist{};
  std::array<uint64_t, kInternalCardinality + 1>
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
  uint8_t root_level = 0;
};

// Functional real-RDMA byte-key Deft tree.
//
// This class is the migration bridge from the old FakeMN variable-key layout
// to the existing real-RDMA SMO implementation. It already uses Deft's 1 KiB
// pages, bucket-pair leaf layout, page SX locks, immutable record pointers and
// B-link right siblings. Independent leaf/internal mutations use page-local
// SX locks; stale split paths recover through right links or the current root.
class DeftByteTree {
 public:
  DeftByteTree(DeftClient* client, DeftRemoteLayout layout,
               DeftRecordStore* records,
               DeftByteIndexCache* index_cache = nullptr,
               DeftFullKeyLeafCache* direct_leaf_cache = nullptr,
               dmindex::cache::LastLevelSlotSnapshotCache*
                   common_slot_cache = nullptr,
               bool inline_fixed_kv = false,
               bool leaf_hash_filter = true,
               DeftParentEdgeProofCache* parent_edge_proof_cache = nullptr);

  [[nodiscard]] task<> initialize_remote();
  [[nodiscard]] task<> put(Slice key, Slice value);
  [[nodiscard]] task<bool> remove(Slice key);
  [[nodiscard]] task<std::optional<KVSlice>> get(Slice key);
  [[nodiscard]] task<std::vector<KVPair>> scan(Slice begin, size_t limit);
  [[nodiscard]] task<DeftByteStructureStats> audit_structure();

  [[nodiscard]] DeftByteTreeStats stats() const noexcept;
  [[nodiscard]] DeftIndexCacheStats cache_stats() const noexcept {
    return index_cache_ ? index_cache_->stats() : DeftIndexCacheStats{};
  }

 private:
  enum class LockMode : uint8_t { Shared, Exclusive };

  struct PathFrame {
    DeftAddr addr = kNullAddr;
    uint8_t level = 0;
  };

  struct SearchResult {
    DeftAddr leaf_addr = kNullAddr;
    DeftByteLeafPage* leaf = nullptr;
    std::vector<PathFrame> path;
    bool leaf_right_link_source_valid = false;
    bool from_direct_cache = false;
    DeftAddr leaf_right_link_source_addr = kNullAddr;
    DeftRecordPtr leaf_right_link_source_lowest = kDeftNullRecordPtr;
    DeftRecordPtr leaf_right_link_source_highest = kDeftNullRecordPtr;
  };

  struct SplitResult {
    DeftRecordPtr separator = kDeftNullRecordPtr;
    DeftRecordPtr lowest = kDeftNullRecordPtr;
    DeftRecordPtr highest = kDeftNullRecordPtr;
    DeftAddr left_addr = kNullAddr;
    DeftAddr right_addr = kNullAddr;
    // Root CAS must compare against the pre-split tagged pointer, while parent
    // publication uses left_addr/right_addr carrying the post-split versions.
    DeftAddr root_expected = kNullAddr;
    uint8_t child_level = 0;
    bool split_root = false;
  };

  struct ParentOwnership {
    size_t owner_count = 0;
    bool stable = false;
    DeftAddr parent_addr = kNullAddr;
    DeftAddr observed_ptr = kNullAddr;
    std::string separator_key;
    uint8_t child_level = 0;
  };

  struct ParentOwnershipPair {
    ParentOwnership left;
    ParentOwnership right;
    size_t parents_scanned = 0;
    size_t tag_mismatches = 0;
    bool enumeration_complete = false;
    bool retry_root_advanced = false;
    DeftAddr root_before = kNullAddr;
    DeftAddr root_after = kNullAddr;
  };

  enum class SearchCachePolicy : uint8_t {
    // Structural writers and SMO recovery must observe the authoritative
    // remote parent path. Per-CN cache invalidation is not globally coherent.
    Bypass,
    // Read-only get/scan may use both the level-1 range route and cached
    // internal pages; leaf OPDV/fence validation still protects stale hits.
    Full,
    // Point Get may first use the exact full-key Leaf hint. Scan and writers
    // never consult it.
    PointRead,
  };

  static constexpr size_t kPageBuf0Offset = 0;
  static constexpr size_t kPageBuf1Offset = kPageSize;
  static constexpr size_t kPageBuf2Offset = kPageSize * 2;
  static constexpr size_t kWordBufOffset = kPageSize * 3;
  static constexpr size_t kRequiredLocalBytes =
      DeftRecordStore::kScratchOffset + 64;

  [[nodiscard]] char* local_base() const noexcept;
  [[nodiscard]] uint64_t* word_buf() const noexcept;
  [[nodiscard]] DeftByteLeafPage* leaf_buf0() const noexcept;
  [[nodiscard]] DeftByteLeafPage* leaf_buf1() const noexcept;
  [[nodiscard]] DeftByteLeafPage* leaf_buf2() const noexcept;
  [[nodiscard]] DeftByteInternalPage* internal_buf0() const noexcept;
  [[nodiscard]] DeftByteInternalPage* internal_buf1() const noexcept;
  [[nodiscard]] DeftByteInternalPage* internal_buf2() const noexcept;

  [[nodiscard]] task<uint64_t> read_u64(uint64_t offset);
  [[nodiscard]] task<> write_u64(uint64_t offset, uint64_t value);
  [[nodiscard]] task<uint64_t> sx_fetch_add(uint64_t lock_offset,
                                            uint64_t add);
  [[nodiscard]] task<> acquire_sx_lock(uint64_t lock_offset, LockMode mode);
  [[nodiscard]] task<> release_sx_lock(uint64_t lock_offset, LockMode mode);
  [[nodiscard]] task<> acquire_page_lock(DeftAddr page_addr, LockMode mode);
  [[nodiscard]] task<> release_page_lock(DeftAddr page_addr, LockMode mode);
  [[nodiscard]] task<> acquire_page_lock_and_read(DeftAddr page_addr,
                                                  LockMode mode, void* page);

  [[nodiscard]] task<DeftAddr> allocate_page();
  [[nodiscard]] task<> read_page(DeftAddr addr, void* page);
  [[nodiscard]] task<> read_leaf_hash_group(
      DeftAddr addr, uint64_t hash, DeftByteLeafPage* page);
  [[nodiscard]] task<bool> validate_common_slot_snapshot(
      const DeftLastLevelSlotSnapshotAdapter::Hit& hit,
      DeftByteLeafEntry& current_entry, DeftByteHeader& current_header,
      uint8_t& current_marker);
  [[nodiscard]] task<std::optional<KVSlice>>
  read_common_slot_snapshot_same_mn(
      Slice key, const DeftLastLevelSlotSnapshotAdapter::Hit& hit,
      const DeftPreparedRecordRead& prepared);
  [[nodiscard]] task<> write_page(DeftAddr addr, const void* page);
  [[nodiscard]] task<bool> install_root(DeftAddr expected, DeftAddr desired);
  [[nodiscard]] task<bool> cas_leaf_record_and_unlock(
      DeftAddr leaf_addr, DeftByteLeafPage* page, DeftByteLeafEntry* entry,
      LeafValue desired, LockMode mode);
  [[nodiscard]] task<bool> install_leaf_entry_and_unlock(
      DeftAddr leaf_addr, DeftByteLeafPage* page, DeftByteLeafEntry* entry,
      uint64_t key_or_hash, DeftValue payload, LockMode mode);

  [[nodiscard]] task<int> compare_record_key(DeftRecordPtr record, Slice key);
  [[nodiscard]] task<bool> key_moves_right(const DeftByteHeader& hdr,
                                           Slice key);
  [[nodiscard]] task<SearchResult> search_leaf(Slice key,
                                                SearchCachePolicy cache_policy);
  [[nodiscard]] task<bool> parent_owns_child(
      const std::vector<PathFrame>& path, DeftAddr child_addr);

  static void init_leaf(DeftByteLeafPage& page, DeftAddr addr,
                        DeftRecordPtr lowest, DeftRecordPtr highest,
                        uint8_t is_root) noexcept;
  static void init_internal(DeftByteInternalPage& page, DeftAddr addr,
                            uint8_t level, DeftRecordPtr lowest,
                            DeftRecordPtr highest,
                            uint8_t is_root) noexcept;
  static bool fill_leaf(
      DeftByteLeafPage& page,
      const std::vector<DeftMaterializedLeafEntry>& entries, size_t begin,
      size_t end) noexcept;
  static std::optional<size_t> choose_leaf_split(
      const std::vector<DeftMaterializedLeafEntry>& entries) noexcept;
  static void rebuild_internal(
      DeftByteInternalPage& page,
      const std::vector<DeftMaterializedInternalEntry>& entries) noexcept;

  [[nodiscard]] task<SplitResult> split_leaf(
      DeftAddr leaf_addr, DeftByteLeafPage old_leaf,
      std::vector<PathFrame> path, DeftRecordPtr new_record, Slice new_key);
  [[nodiscard]] task<> insert_into_parent(std::vector<PathFrame> path,
                                          SplitResult split,
                                          int recovery_budget = 64);
  [[nodiscard]] task<SplitResult> split_internal(
      DeftAddr node_addr, DeftByteInternalPage old_node,
      std::vector<DeftMaterializedInternalEntry> entries);
  [[nodiscard]] task<bool> create_new_root(const SplitResult& split);
  [[nodiscard]] task<std::vector<PathFrame>> recover_parent_path(
      const SplitResult& split);
  [[nodiscard]] task<bool> repair_missing_left_child_from_parent(
      const std::vector<PathFrame>& ancestors, DeftAddr parent_addr,
      const DeftByteInternalPage& parent, const SplitResult& split,
      int recovery_budget);
  [[nodiscard]] task<DeftByteInternalPage>
  read_internal_page_for_ownership_bypass(DeftAddr page_addr);
  [[nodiscard]] task<DeftByteHeader>
  read_child_header_for_ownership_bypass(DeftAddr page_addr);
  [[nodiscard]] task<std::string> minimal_parent_failure_dump(
      const SplitResult& split, DeftAddr parent_addr);
  [[nodiscard]] task<DeftParentEdgeProof> make_parent_edge_proof(
      const SplitResult& split);
  [[nodiscard]] task<ParentOwnershipPair>
  locate_parent_ownership_pair_by_address_bypass(const SplitResult& split);
  void note_parent_return(const char* reason, bool completion_observed,
                          bool publication_progress) noexcept;

  DeftClient* client_ = nullptr;
  DeftRemoteLayout layout_;
  DeftRecordStore* records_ = nullptr;
  DeftByteIndexCache* index_cache_ = nullptr;
  DeftFullKeyLeafCache* direct_leaf_cache_ = nullptr;
  dmindex::cache::LastLevelSlotSnapshotCache* common_slot_cache_ = nullptr;
  DeftParentEdgeProofCache* parent_edge_proof_cache_ = nullptr;
  bool inline_fixed_kv_ = false;
  DeftBytePageOps page_ops_;
  DeftAddr root_cache_ = kNullAddr;
  const char* parent_recovery_reason_ = "none";
  const char* parent_repair_reason_ = "none";
  uint64_t parent_repair_follows_ = 0;
  DeftAddr parent_repair_start_ = kNullAddr;
  DeftAddr parent_repair_last_ = kNullAddr;
  DeftAddr parent_repair_sibling_ = kNullAddr;
  DeftAddr parent_repair_target_ = kNullAddr;
  const char* last_parent_return_reason_ = "none";
  std::string parent_ownership_dump_;
  std::vector<DeftAddr> parent_root_retry_history_;
  uint64_t current_parent_root_retries_ = 0;
  DeftAddr last_parent_root_before_ = kNullAddr;
  DeftAddr last_parent_root_after_ = kNullAddr;
  DeftByteTreeStats stats_;
};

}  // namespace index_bench::deft
