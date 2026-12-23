#pragma once

#include "deft/deft_byte_node.h"
#include "dmindex/last_level_slot_snapshot_cache.h"

#include <optional>

namespace index_bench::deft {

enum class DeftCombinedReadPart : uint8_t {
  Record = 0,
  LeafHeader = 1,
  LeafCacheline = 2,
};

struct DeftSameMnCombinedReadPlan {
  bool eligible = false;
  std::array<DeftCombinedReadPart, 3> order{
      DeftCombinedReadPart::Record, DeftCombinedReadPart::LeafHeader,
      DeftCombinedReadPart::LeafCacheline};
};

struct DeftLeafCachelineValidationPlan {
  bool valid = false;
  size_t cacheline_offset = 0;
  size_t entry_offset_in_cacheline = 0;
};

inline constexpr DeftLeafCachelineValidationPlan
deft_leaf_cacheline_validation_plan(uint8_t slot_index) noexcept {
  static_assert(sizeof(DeftByteLeafEntry) == 16);
  static_assert(kAssociativity * sizeof(DeftByteLeafEntry) == 64);
  DeftLeafCachelineValidationPlan plan;
  if (slot_index >= kLeafCardinality) return plan;
  const size_t slot_offset =
      kHeaderSize + static_cast<size_t>(slot_index) *
                        sizeof(DeftByteLeafEntry);
  const size_t cacheline_slot =
      (static_cast<size_t>(slot_index) / kAssociativity) * kAssociativity;
  plan.cacheline_offset =
      kHeaderSize + cacheline_slot * sizeof(DeftByteLeafEntry);
  plan.entry_offset_in_cacheline = slot_offset - plan.cacheline_offset;
  plan.valid = plan.cacheline_offset + 64 <= kPageSize &&
               plan.entry_offset_in_cacheline +
                       sizeof(DeftByteLeafEntry) <=
                   64;
  return plan;
}

inline constexpr DeftSameMnCombinedReadPlan
deft_same_mn_combined_read_plan(uint8_t record_mem_id, uint8_t leaf_mem_id,
                                uint64_t embedded_record_length) noexcept {
  DeftSameMnCombinedReadPlan plan;
  plan.eligible = record_mem_id == leaf_mem_id &&
                  embedded_record_length != 0;
  return plan;
}

class DeftLastLevelSlotSnapshotAdapter {
 public:
  using Core = dmindex::cache::LastLevelSlotSnapshotCache;
  struct Hit {
    Core::Hit core;
    uint64_t owner_raw = 0;
    uint64_t key_hash = 0;
    uint64_t record_raw = 0;
    uint8_t slot_index = 0;
    uint8_t owner_epoch = 0;
  };

  struct Decoded {
    DeftByteLeafEntry entry{};
    DeftValue record_pointer = kDeftValueNull;
  };

  explicit DeftLastLevelSlotSnapshotAdapter(Core* core) : core_(core) {}

  bool record(Slice key, DeftAddr tagged_leaf, uint8_t slot_index,
              const DeftByteLeafEntry& entry) noexcept {
    if (core_ == nullptr || deft_addr_is_null(tagged_leaf) ||
        !entry.valid(false) || slot_index >= kLeafCardinality ||
        entry.hash != hash_deft_key(key)) {
      return false;
    }
    const uint8_t epoch = deft_addr_node_version(tagged_leaf);
    const uint16_t metadata = static_cast<uint16_t>(slot_index) |
                              (static_cast<uint16_t>(epoch) << 6);
    return core_->record(entry.hash, deft_addr_offset(tagged_leaf),
                         entry.record.raw, metadata);
  }

  [[nodiscard]] std::optional<Hit> find(Slice key) const noexcept {
    if (core_ == nullptr) return std::nullopt;
    std::optional<Core::Hit> core_hit =
        core_->find_key([&]() noexcept { return hash_deft_key(key); });
    if (!core_hit.has_value()) return std::nullopt;
    Hit hit;
    hit.core = *core_hit;
    hit.owner_raw = core_hit->owner_raw;
    hit.key_hash = core_hit->tag;
    hit.record_raw = core_hit->payload_raw;
    hit.slot_index = static_cast<uint8_t>(core_hit->metadata & 0x3fU);
    hit.owner_epoch = static_cast<uint8_t>(core_hit->metadata >> 6);
    return hit;
  }

  bool invalidate(const Hit& hit) noexcept {
    return core_ != nullptr && core_->invalidate(hit.core);
  }

  static std::optional<Decoded> decode(const Hit& hit) noexcept {
    Decoded decoded;
    decoded.entry.record.raw = hit.record_raw;
    decoded.entry.hash = hit.key_hash;
    if (!decoded.entry.valid(false)) return std::nullopt;
    decoded.record_pointer = decoded.entry.record.val;
    return decoded;
  }

  static bool trailing_valid(const Hit& hit,
                             const DeftByteHeader& current_header,
                             uint8_t current_cacheline_marker,
                             const DeftByteLeafEntry& current_entry,
                             bool full_key_matches) noexcept {
    const uint8_t epoch = current_header.version & kDeftAddrClVerMask;
    return full_key_matches && current_header.level == 0 &&
           current_header.my_addr == deft_addr_offset(hit.owner_raw) &&
           epoch == hit.owner_epoch &&
           (current_cacheline_marker & kDeftAddrClVerMask) == epoch &&
           current_entry.valid(false) &&
           current_entry.record.raw == hit.record_raw &&
           current_entry.hash == hit.key_hash;
  }

  static constexpr uint32_t validation_stages(uint8_t record_mem_id,
                                               uint8_t leaf_mem_id) noexcept {
    return Core::trailing_validation_stages(record_mem_id, leaf_mem_id);
  }

 private:
  Core* core_ = nullptr;
};

}  // namespace index_bench::deft
