#pragma once

#include "aiordma_common.h"
#include "deft/deft_byte_node.h"
#include "deft/deft_record_store.h"

#include <optional>
#include <string>
#include <vector>

namespace index_bench::deft {

struct DeftMaterializedLeafEntry {
  DeftByteLeafEntry entry;
  std::string key;
};

struct DeftMaterializedInternalEntry {
  DeftByteInternalEntry entry;
  std::string separator;
};

struct DeftMaterializedInternalPage {
  std::vector<DeftMaterializedInternalEntry> entries;
  std::string lowest;
  std::string highest;
  bool lowest_unbounded = true;
  bool highest_unbounded = true;
};

struct DeftByteLeafProbe {
  bool in_range = true;
  DeftByteLeafEntry* entry = nullptr;
  uint8_t slot_index = UINT8_MAX;
  std::optional<KVSlice> record;
};

struct DeftByteChildSearch {
  DeftAddr addr = kNullAddr;
  DeftRecordPtr lower = kDeftNullRecordPtr;
  DeftRecordPtr upper = kDeftNullRecordPtr;
  bool upper_known = false;
};

// Resolves opaque record pointers only where byte-key correctness requires it.
// Hashes and normalized prefixes may reduce the candidate set, but neither is
// accepted as proof of equality or ordering.
class DeftBytePageOps {
 public:
  explicit DeftBytePageOps(DeftRecordStore* records,
                           bool inline_fixed_kv = false,
                           bool leaf_hash_filter = true)
      : records_(records),
        inline_fixed_kv_(inline_fixed_kv),
        leaf_hash_filter_(leaf_hash_filter) {}

  [[nodiscard]] task<DeftByteLeafProbe> probe_leaf(
      DeftByteLeafPage& page, Slice key, bool check_range = true,
      bool materialize_value = true);
  [[nodiscard]] task<std::vector<DeftMaterializedLeafEntry>>
  materialize_leaf(const DeftByteLeafPage& page);
  [[nodiscard]] task<std::vector<DeftMaterializedInternalEntry>>
  materialize_internal(const DeftByteInternalPage& page);
  [[nodiscard]] task<DeftMaterializedInternalPage>
  materialize_internal_with_bounds(const DeftByteInternalPage& page,
                                    bool include_bounds);
  [[nodiscard]] task<DeftByteChildSearch> find_child(
      const DeftByteInternalPage& page, Slice key);

  static DeftByteChildSearch find_child_materialized(
      const DeftByteInternalPage& page,
      const std::vector<DeftMaterializedInternalEntry>& entries, Slice key);

  [[nodiscard]] uint64_t leaf_hash_checks() const noexcept {
    return leaf_hash_checks_;
  }
  [[nodiscard]] uint64_t leaf_hash_rejects() const noexcept {
    return leaf_hash_rejects_;
  }

 private:
  [[nodiscard]] static std::string inline_key(
      const DeftByteLeafEntry& entry);
  [[nodiscard]] static uint64_t inline_value(
      const DeftByteLeafEntry& entry) noexcept;

  DeftRecordStore* records_ = nullptr;
  bool inline_fixed_kv_ = false;
  bool leaf_hash_filter_ = true;
  uint64_t leaf_hash_checks_ = 0;
  uint64_t leaf_hash_rejects_ = 0;
};

}  // namespace index_bench::deft
