#pragma once

#include "chime/chime_rdma_layout.h"
#include "dmindex/last_level_slot_snapshot_cache.h"

#include <optional>

namespace chime_index {

enum class ChimeCombinedReadPart : uint8_t {
  Record = 0,
  LeafHeader = 1,
  VersionedSegment = 2,
};

struct ChimeSameMnCombinedReadPlan {
  bool eligible = false;
  std::array<ChimeCombinedReadPart, 3> order{
      ChimeCombinedReadPart::Record, ChimeCombinedReadPart::LeafHeader,
      ChimeCombinedReadPart::VersionedSegment};
};

inline constexpr ChimeSameMnCombinedReadPlan
chime_same_mn_combined_read_plan(uint8_t record_mem_id, uint8_t leaf_mem_id,
                                 uint64_t embedded_record_length,
                                 uint32_t segment_count) noexcept {
  ChimeSameMnCombinedReadPlan plan;
  plan.eligible = record_mem_id == leaf_mem_id &&
                  embedded_record_length != 0 && segment_count == 1;
  return plan;
}

class ChimeLastLevelSlotSnapshotAdapter {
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
    ChimeRemoteLeafEntry entry{};
    mart::KVRecordPointer record;
  };

  explicit ChimeLastLevelSlotSnapshotAdapter(Core* core) : core_(core) {}

  bool record(mart::Key key, uint64_t leaf_raw, uint8_t leaf_epoch,
              uint8_t slot_index, const ChimeRemoteLeafEntry& entry) noexcept {
    if (core_ == nullptr || entry.payload_kind != kChimePayloadRecord ||
        entry.record_payload.record == 0 || slot_index >= kChimeLeafSpanSize ||
        entry.record_payload.key_hash != key_hash(key)) {
      return false;
    }
    const uint16_t metadata = static_cast<uint16_t>(slot_index) |
                              (static_cast<uint16_t>(leaf_epoch) << 6);
    return core_->record(entry.record_payload.key_hash, leaf_raw,
                         entry.record_payload.record, metadata);
  }

  [[nodiscard]] std::optional<Hit> find(mart::Key key) const noexcept {
    if (core_ == nullptr) return std::nullopt;
    std::optional<Core::Hit> core_hit =
        core_->find_key([&]() noexcept { return key_hash(key); });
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
    decoded.entry.payload_kind = kChimePayloadRecord;
    decoded.entry.record_payload.record = hit.record_raw;
    decoded.entry.record_payload.key_hash = hit.key_hash;
    decoded.record =
        chime_unpack_record_pointer(decoded.entry.record_payload.record);
    if (!decoded.record.valid()) return std::nullopt;
    return decoded;
  }

  // The caller obtains current_entry only after the versioned segment decoder
  // has accepted every covered cacheline marker and the remote Leaf header.
  // full_key_matches is the final authority after reading the cached pointer.
  static bool trailing_valid(const Hit& hit,
                             const ChimeRemoteLeafEntry& current_entry,
                             bool segment_decoded, bool header_valid,
                             uint8_t current_leaf_epoch,
                             bool full_key_matches) noexcept {
    return segment_decoded && header_valid && full_key_matches &&
           current_leaf_epoch == hit.owner_epoch &&
           current_entry.payload_kind == kChimePayloadRecord &&
           current_entry.record_payload.record == hit.record_raw &&
           current_entry.record_payload.key_hash == hit.key_hash;
  }

  static constexpr uint32_t validation_stages(uint8_t record_mem_id,
                                               uint8_t leaf_mem_id) noexcept {
    return Core::trailing_validation_stages(record_mem_id, leaf_mem_id);
  }

 private:
  static uint64_t key_hash(mart::Key key) noexcept {
    uint64_t hash = 14695981039346656037ULL;
    for (uint64_t i = 0; i < key.len; ++i) {
      hash ^= static_cast<uint8_t>(key.data[i]);
      hash *= 1099511628211ULL;
    }
    return hash;
  }

  Core* core_ = nullptr;
};

}  // namespace chime_index
