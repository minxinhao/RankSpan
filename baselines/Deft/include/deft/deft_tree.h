#pragma once

#include "aiordma_common.h"
#include "deft/deft_index_cache.h"
#include "deft/deft_node.h"
#include "deft/deft_rdma_ctx.h"
#include "storage/index_kv.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace index_bench::deft {

struct DeftTreeStats {
  uint64_t leaf_splits = 0;
  uint64_t internal_splits = 0;
  uint64_t root_splits = 0;
  uint64_t leaf_right_link_follows = 0;
  uint64_t internal_right_link_follows = 0;
  uint64_t parent_sibling_follows = 0;
  uint64_t parent_recovery_attempts = 0;
  uint64_t parent_recovery_successes = 0;
  uint64_t parent_recovery_failures = 0;
  uint64_t parent_recovery_budget_exhausted = 0;
  uint64_t stale_parent_retries = 0;
  uint64_t ancestor_hint_refreshes = 0;
  uint64_t leaf_parent_link_repairs = 0;
  uint64_t internal_parent_link_repairs = 0;
  uint64_t parent_duplicate_inserts = 0;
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

class DeftTree {
 public:
  DeftTree(DeftClient* client, DeftRemoteLayout layout,
           DeftOptions options = {},
           DeftIndexCache* shared_index_cache = nullptr);

  [[nodiscard]] task<> initialize_remote();

  [[nodiscard]] task<> put_u64(DeftKey key, DeftValue value);
  [[nodiscard]] task<bool> remove_u64(DeftKey key);
  [[nodiscard]] task<std::optional<DeftValue>> get_u64(DeftKey key);
  [[nodiscard]] task<std::vector<std::pair<DeftKey, DeftValue>>> scan_u64(
      DeftKey begin, size_t limit);
  [[nodiscard]] DeftIndexCacheStats cache_stats() const noexcept;
  [[nodiscard]] DeftTreeStats tree_stats() const noexcept;

  [[nodiscard]] DeftRemoteLayout layout() const noexcept { return layout_; }

 private:
  struct PathFrame {
    DeftAddr addr = kNullAddr;
    uint8_t level = 0;
    DeftKey lowest = kDeftMinKey;
    DeftKey highest = kDeftMaxKey;
  };

  struct LeafRightLinkSource {
    bool valid = false;
    DeftAddr child_addr = kNullAddr;
    DeftKey lowest = kDeftMinKey;
    DeftKey highest = kDeftMaxKey;
  };

  struct InternalRightLinkSource {
    bool valid = false;
    uint8_t child_level = 0;
    DeftAddr left_child_addr = kNullAddr;
    DeftKey left_lowest = kDeftMinKey;
    DeftAddr right_child_addr = kNullAddr;
    DeftKey right_lowest = kDeftMinKey;
  };

  struct SearchResult {
    DeftAddr leaf_addr = kNullAddr;
    LeafPage* leaf = nullptr;
    int leaf_right_link_follows = 0;
    bool from_cache = false;
    DeftIndexCacheHit cache_hit;
    LeafRightLinkSource leaf_right_link_source;
    InternalRightLinkSource internal_right_link_source;
    std::vector<PathFrame> path;
  };

  struct SplitResult {
    DeftKey split_key = 0;
    DeftKey left_child_key = 0;
    DeftAddr left_child_addr = kNullAddr;
    DeftAddr right_child_addr = kNullAddr;
    bool inserted = true;
  };

  struct InternalInsertResult {
    bool inserted = false;
    bool refresh_ancestor = false;
    bool stale_parent = false;
    Header child_hdr;
  };

  enum class LeafReadMode : uint8_t {
    AddressOnly,
    HeaderOnly,
    BucketPair,
    FullPage,
  };

  enum class LockMode : uint8_t {
    Shared,
    Exclusive,
  };

  static constexpr size_t kPageBuf0Offset = 0;
  static constexpr size_t kPageBuf1Offset = kPageSize;
  static constexpr size_t kPageBuf2Offset = kPageSize * 2;
  static constexpr size_t kWordBufOffset = kPageSize * 3;
  static constexpr size_t kRequiredLocalBytes = kPageSize * 3 + 64;
  static constexpr int kDefaultParentRecoveryBudget = 64;

  [[nodiscard]] char* local_base() const noexcept;
  [[nodiscard]] void* local_at(size_t offset) const noexcept;
  [[nodiscard]] uint64_t* word_buf() const noexcept;
  [[nodiscard]] LeafPage* leaf_buf0() const noexcept;
  [[nodiscard]] LeafPage* leaf_buf1() const noexcept;
  [[nodiscard]] InternalPage* internal_buf0() const noexcept;
  [[nodiscard]] InternalPage* internal_buf1() const noexcept;

  [[nodiscard]] task<uint64_t> read_u64(uint64_t offset);
  [[nodiscard]] task<> write_u64(uint64_t offset, uint64_t value);

  [[nodiscard]] uint64_t page_lock_offset(DeftAddr page_addr) const noexcept;
  [[nodiscard]] task<uint64_t> sx_fetch_add(uint64_t lock_offset,
                                            uint64_t add);
  [[nodiscard]] task<> acquire_sx_lock(uint64_t lock_offset, LockMode mode,
                                       bool upgrade_from_shared = false);
  [[nodiscard]] task<> release_sx_lock(uint64_t lock_offset, LockMode mode);
  [[nodiscard]] task<> acquire_smo_lock();
  [[nodiscard]] task<> release_smo_lock();
  [[nodiscard]] task<> acquire_page_lock_and_read(
      DeftAddr page_addr, LockMode mode, bool upgrade_from_shared,
      uint64_t read_offset, void* read_buf, uint32_t read_len);
  [[nodiscard]] task<> acquire_page_lock(DeftAddr page_addr, LockMode mode,
                                         bool upgrade_from_shared = false);
  [[nodiscard]] task<> release_page_lock(DeftAddr page_addr, LockMode mode);

  [[nodiscard]] task<DeftAddr> allocate_page();
  [[nodiscard]] task<> write_page(DeftAddr addr, const void* page);
  [[nodiscard]] task<> read_page(DeftAddr addr, void* page);
  [[nodiscard]] task<bool> install_root_ptr(DeftAddr expected_old_root,
                                            DeftAddr new_root);
  [[nodiscard]] task<> write_page_pair(DeftAddr first_addr,
                                       const void* first_page,
                                       DeftAddr second_addr,
                                       const void* second_page);
  [[nodiscard]] task<> write_page_pair_and_unlock(
      DeftAddr first_addr, const void* first_page, DeftAddr second_addr,
      const void* second_page, DeftAddr locked_page_addr, LockMode mode);

  [[nodiscard]] task<> read_leaf_bucket_pair(DeftAddr leaf_addr, DeftKey key,
                                             LeafPage* page);
  [[nodiscard]] task<> read_leaf_header_and_bucket_pair(DeftAddr leaf_addr,
                                                        DeftKey key,
                                                        LeafPage* page);
  [[nodiscard]] task<SearchResult> leaf_page_search_from(
      DeftAddr leaf_addr, std::vector<PathFrame> path, DeftKey key,
      LeafReadMode leaf_read_mode, int max_right_link_follows,
      LeafRightLinkSource right_link_source);
  [[nodiscard]] task<SearchResult> search_leaf_with_cache(
      DeftKey key, LeafReadMode leaf_read_mode);
  [[nodiscard]] task<bool> parent_routes_to_leaf(const SearchResult& target,
                                                 DeftKey key);
  [[nodiscard]] task<bool> cas_leaf_value_raw(DeftAddr leaf_addr,
                                              LeafPage* page,
                                              LeafEntry* entry,
                                              LeafValue desired);
  [[nodiscard]] task<bool> cas_leaf_value(DeftAddr leaf_addr, LeafPage* page,
                                          LeafEntry* entry, DeftValue value);
  [[nodiscard]] task<bool> cas_leaf_value_raw_and_unlock(
      DeftAddr leaf_addr, LeafPage* page, LeafEntry* entry,
      LeafValue desired, LockMode mode);
  [[nodiscard]] task<bool> cas_leaf_value_and_unlock(
      DeftAddr leaf_addr, LeafPage* page, LeafEntry* entry, DeftValue value,
      LockMode mode);
  [[nodiscard]] task<bool> install_leaf_entry(DeftAddr leaf_addr,
                                              LeafPage* page,
                                              LeafEntry* entry, DeftKey key,
                                              DeftValue value);
  [[nodiscard]] task<bool> install_leaf_entry_and_unlock(
      DeftAddr leaf_addr, LeafPage* page, LeafEntry* entry, DeftKey key,
      DeftValue value, LockMode mode);
  [[nodiscard]] task<SearchResult> page_search(DeftKey key,
                                               LeafReadMode leaf_read_mode);
  [[nodiscard]] task<std::vector<PathFrame>> recover_parent_path(
      DeftKey key, uint8_t child_level,
      DeftAddr child_addr = kNullAddr);
  [[nodiscard]] task<> leaf_page_store(DeftKey key, DeftValue value);
  [[nodiscard]] task<bool> leaf_page_del(DeftKey key);
  [[nodiscard]] task<SplitResult> split_leaf_and_insert(
      const SearchResult& target, DeftKey key, DeftValue value);
  [[nodiscard]] task<bool> repair_leaf_parent_link_from_right_link(
      const SearchResult& target);
  [[nodiscard]] task<bool> repair_internal_parent_link_from_right_link(
      const SearchResult& target);
  [[nodiscard]] task<bool> repair_missing_left_child_from_parent(
      DeftAddr parent_addr, InternalPage parent_snapshot,
      std::vector<PathFrame> path, int parent_pos, uint8_t child_level,
      DeftKey missing_child_key, DeftAddr missing_child_addr,
      int recovery_budget);
  [[nodiscard]] task<> insert_into_parent(std::vector<PathFrame> path,
                                          int parent_pos, uint8_t child_level,
                                          DeftKey split_key,
                                          DeftAddr right_addr,
                                          DeftKey left_child_key,
                                          DeftAddr left_child_addr);
  [[nodiscard]] task<> insert_into_internal_or_split(
      DeftAddr parent_addr, std::vector<PathFrame> path, int parent_pos,
      uint8_t child_level, DeftKey split_key, DeftAddr right_addr,
      DeftKey left_child_key, DeftAddr left_child_addr,
      int recovery_budget = kDefaultParentRecoveryBudget,
      InternalRightLinkSource parent_link_source = InternalRightLinkSource{
          false, 0, kNullAddr, kDeftMinKey, kNullAddr, kDeftMinKey});
  [[nodiscard]] task<bool> insert_into_recovered_parent(
      uint8_t child_level, DeftKey recovery_key, DeftKey split_key,
      DeftAddr right_addr, DeftKey left_child_key, DeftAddr left_child_addr,
      int recovery_budget);
  [[nodiscard]] task<InternalInsertResult> try_insert_internal_entry_cas8(
      InternalPage& parent, DeftAddr parent_addr, DeftKey split_key,
      DeftAddr right_addr, DeftKey left_child_key, DeftAddr left_child_addr);
  [[nodiscard]] task<> publish_internal_entry_cas8(
      DeftAddr parent_addr, InternalPage* page, int record_idx, DeftKey key,
      DeftAddr child_addr);
  [[nodiscard]] task<> cas_internal_ptr(DeftAddr parent_addr,
                                        InternalPage* page, DeftAddr* slot,
                                        DeftAddr desired);
  [[nodiscard]] task<> refresh_ancestor_child_hint(
      const std::vector<PathFrame>& path, int child_pos, DeftAddr child_addr,
      const Header& child_hdr);
  [[nodiscard]] task<> split_internal_and_propagate(
      InternalPage& node, DeftAddr node_addr, std::vector<PathFrame> path,
      int parent_pos, uint8_t child_level,
      std::vector<InternalEntry> entries);
  [[nodiscard]] static int path_pos_for_level(
      const std::vector<PathFrame>& path, uint8_t level) noexcept;

  DeftClient* client_ = nullptr;
  DeftRemoteLayout layout_;
  DeftOptions options_;
  std::unique_ptr<DeftIndexCache> owned_index_cache_;
  DeftIndexCache* index_cache_ = nullptr;
  DeftTreeStats stats_;
  DeftAddr root_cache_ = kNullAddr;
};

} // namespace index_bench::deft
