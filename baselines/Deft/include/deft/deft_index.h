#pragma once

#include "aiordma_common.h"
#include "deft/deft_local_lock_table.h"
#include "deft/deft_byte_index_cache.h"
#include "deft/deft_byte_tree.h"
#include "deft/deft_node.h"
#include "deft/deft_record_store.h"
#include "deft/deft_tree.h"
#include "storage/index_kv.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace index_bench::deft {

// Real-RDMA Deft trace adapter for the common replay_trace_task interface.
// The first migration stage supports the original paper's fixed 8-byte
// key/value fast path and stores pages directly in the remote MR.
class DeftIndex {
 public:
  DeftIndex(DeftClient* client, DeftRemoteLayout layout,
            DeftOptions options = {},
            DeftLocalLockTable* local_lock_table = nullptr,
            DeftIndexCache* shared_index_cache = nullptr,
            DeftByteIndexCache* shared_byte_index_cache = nullptr,
            DeftFullKeyLeafCache* shared_full_key_leaf_cache = nullptr,
            DeftByteLocalLockTable* byte_local_lock_table = nullptr,
            dmindex::cache::LastLevelSlotSnapshotCache*
                shared_common_slot_cache = nullptr,
            DeftParentEdgeProofCache* shared_parent_edge_proof_cache = nullptr);

  [[nodiscard]] task<> initialize_remote();

  [[nodiscard]] task<> put(const index_bench::ByteKey& key,
                           const index_bench::ByteValue& value);
  [[nodiscard]] task<> remove(const index_bench::ByteKey& key);
  [[nodiscard]] task<std::optional<index_bench::KVSlice>> get(
      const index_bench::ByteKey& key);
  [[nodiscard]] task<std::vector<index_bench::KVPair>> scan(
      const index_bench::ByteKey& begin, size_t limit);
  [[nodiscard]] DeftIndexCacheStats cache_stats() const noexcept;
  [[nodiscard]] DeftTreeStats tree_stats() const noexcept;
  [[nodiscard]] DeftLocalLockStats local_lock_stats() const noexcept;
  [[nodiscard]] DeftRecordStoreStats record_store_stats() const noexcept;
  [[nodiscard]] task<DeftByteStructureStats> audit_byte_structure();

 private:
  static uint64_t read_u64_slice(const index_bench::Slice& slice,
                                 const char* what);
  static uint64_t tree_key_from_slice(const index_bench::Slice& slice,
                                      const char* what);
  static bool needs_remote_kv_record(const index_bench::Slice& key,
                                     const index_bench::Slice& value);

  DeftClient* client_ = nullptr;
  DeftLocalLockTable* local_lock_table_ = nullptr;
  DeftByteLocalLockTable* byte_local_lock_table_ = nullptr;
  DeftLocalLockStats byte_local_lock_stats_;
  DeftRecordStore record_store_;
  bool native_byte_keys_ = false;
  std::unique_ptr<DeftByteTree> byte_tree_;
  std::unique_ptr<DeftTree> tree_;
};

} // namespace index_bench::deft
