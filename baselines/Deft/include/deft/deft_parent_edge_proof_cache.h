#pragma once

#include "deft/deft_byte_node.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace index_bench::deft {

struct DeftParentEdgeProof {
  DeftAddr root_raw = kNullAddr;
  DeftAddr left_raw = kNullAddr;
  DeftAddr right_raw = kNullAddr;
  DeftRecordPtr lowest = kDeftNullRecordPtr;
  DeftRecordPtr separator = kDeftNullRecordPtr;
  DeftRecordPtr highest = kDeftNullRecordPtr;

  [[nodiscard]] bool valid() const noexcept {
    return !deft_addr_is_null(root_raw) && !deft_addr_is_null(left_raw) &&
           !deft_addr_is_null(right_raw) &&
           lowest != kDeftNullRecordPtr &&
           separator != kDeftNullRecordPtr &&
           highest != kDeftNullRecordPtr;
  }

  [[nodiscard]] bool same_as(const DeftParentEdgeProof& other) const noexcept {
    return root_raw == other.root_raw && left_raw == other.left_raw &&
           right_raw == other.right_raw && lowest == other.lowest &&
           separator == other.separator && highest == other.highest;
  }
};

struct DeftParentEdgeProofCacheStats {
  uint64_t searches = 0;
  uint64_t hits = 0;
  uint64_t misses = 0;
  uint64_t records = 0;
  uint64_t publish_races = 0;
  uint64_t replacements = 0;
};

// A bounded CN-local memo of a completed monotonic parent edge.  Every field
// that makes the proof authoritative is stored and compared: current root,
// both tagged children and all three split fence-record pointers.  A collision
// or any structural change is therefore a miss and falls back to the remote
// ownership proof; it can never create a false hit.
class DeftParentEdgeProofCache {
 public:
  static constexpr size_t kEntryBytes = 64;

  explicit DeftParentEdgeProofCache(size_t entries = 0)
      : slot_count_(entries) {
    if (slot_count_ != 0) slots_ = std::make_unique<Slot[]>(slot_count_);
  }

  DeftParentEdgeProofCache(const DeftParentEdgeProofCache&) = delete;
  DeftParentEdgeProofCache& operator=(const DeftParentEdgeProofCache&) =
      delete;

  [[nodiscard]] bool enabled() const noexcept { return slot_count_ != 0; }
  [[nodiscard]] size_t capacity() const noexcept { return slot_count_; }
  [[nodiscard]] size_t allocated_bytes() const noexcept {
    return slot_count_ * sizeof(Slot);
  }

  [[nodiscard]] bool contains(const DeftParentEdgeProof& proof) const noexcept {
    stats_.searches.fetch_add(1, std::memory_order_relaxed);
    if (!enabled() || !proof.valid()) {
      stats_.misses.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    const Slot& slot = slots_[slot_index(proof)];
    const uint64_t before = slot.state.load(std::memory_order_acquire);
    if ((before & kBusy) != 0 || (before & kValid) == 0) {
      stats_.misses.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    const DeftParentEdgeProof observed{
        slot.root_raw.load(std::memory_order_relaxed),
        slot.left_raw.load(std::memory_order_relaxed),
        slot.right_raw.load(std::memory_order_relaxed),
        slot.lowest.load(std::memory_order_relaxed),
        slot.separator.load(std::memory_order_relaxed),
        slot.highest.load(std::memory_order_relaxed)};
    std::atomic_thread_fence(std::memory_order_acquire);
    const uint64_t after = slot.state.load(std::memory_order_relaxed);
    if (before != after || !observed.same_as(proof)) {
      stats_.misses.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    stats_.hits.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  bool record(const DeftParentEdgeProof& proof) noexcept {
    if (!enabled() || !proof.valid()) return false;
    Slot& slot = slots_[slot_index(proof)];
    uint64_t observed = slot.state.load(std::memory_order_acquire);
    if ((observed & kBusy) != 0 ||
        !slot.state.compare_exchange_strong(observed, observed | kBusy,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
      stats_.publish_races.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    if ((observed & kValid) != 0) {
      stats_.replacements.fetch_add(1, std::memory_order_relaxed);
    }
    slot.root_raw.store(proof.root_raw, std::memory_order_relaxed);
    slot.left_raw.store(proof.left_raw, std::memory_order_relaxed);
    slot.right_raw.store(proof.right_raw, std::memory_order_relaxed);
    slot.lowest.store(proof.lowest, std::memory_order_relaxed);
    slot.separator.store(proof.separator, std::memory_order_relaxed);
    slot.highest.store(proof.highest, std::memory_order_relaxed);
    slot.state.store(next_generation(observed) | kValid,
                     std::memory_order_release);
    stats_.records.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  [[nodiscard]] DeftParentEdgeProofCacheStats stats() const noexcept {
    return DeftParentEdgeProofCacheStats{
        stats_.searches.load(std::memory_order_relaxed),
        stats_.hits.load(std::memory_order_relaxed),
        stats_.misses.load(std::memory_order_relaxed),
        stats_.records.load(std::memory_order_relaxed),
        stats_.publish_races.load(std::memory_order_relaxed),
        stats_.replacements.load(std::memory_order_relaxed)};
  }

  void clear_quiescent() noexcept {
    if (!enabled()) return;
    for (size_t i = 0; i < slot_count_; ++i) {
      Slot& slot = slots_[i];
      const uint64_t old = slot.state.load(std::memory_order_relaxed);
      slot.state.store(next_generation(old), std::memory_order_relaxed);
    }
  }

 private:
  struct alignas(64) Slot {
    std::atomic<uint64_t> state{0};
    std::atomic<uint64_t> root_raw{0};
    std::atomic<uint64_t> left_raw{0};
    std::atomic<uint64_t> right_raw{0};
    std::atomic<uint64_t> lowest{0};
    std::atomic<uint64_t> separator{0};
    std::atomic<uint64_t> highest{0};
  };
  static_assert(sizeof(Slot) == kEntryBytes);

  struct AtomicStats {
    mutable std::atomic<uint64_t> searches{0};
    mutable std::atomic<uint64_t> hits{0};
    mutable std::atomic<uint64_t> misses{0};
    std::atomic<uint64_t> records{0};
    std::atomic<uint64_t> publish_races{0};
    std::atomic<uint64_t> replacements{0};
  };

  static constexpr uint64_t kValid = 1;
  static constexpr uint64_t kBusy = 1ULL << 63;
  static constexpr uint64_t kGenerationIncrement = 2;
  static constexpr uint64_t kGenerationMask = ~(kBusy | kValid);

  [[nodiscard]] static uint64_t mix(uint64_t value) noexcept {
    value ^= value >> 30;
    value *= 0xbf58476d1ce4e5b9ULL;
    value ^= value >> 27;
    value *= 0x94d049bb133111ebULL;
    return value ^ (value >> 31);
  }

  [[nodiscard]] size_t slot_index(
      const DeftParentEdgeProof& proof) const noexcept {
    uint64_t hash = mix(proof.root_raw);
    hash = mix(hash ^ proof.left_raw);
    hash = mix(hash ^ proof.right_raw);
    hash = mix(hash ^ proof.lowest);
    hash = mix(hash ^ proof.separator);
    hash = mix(hash ^ proof.highest);
    return static_cast<size_t>(hash % slot_count_);
  }

  [[nodiscard]] static uint64_t next_generation(uint64_t state) noexcept {
    return ((state & kGenerationMask) + kGenerationIncrement) &
           kGenerationMask;
  }

  size_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  AtomicStats stats_;
};

}  // namespace index_bench::deft
