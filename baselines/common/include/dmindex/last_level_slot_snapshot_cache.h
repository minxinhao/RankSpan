#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string_view>

namespace dmindex::cache {

struct SlotSnapshotCacheStats {
  uint64_t searches = 0;
  uint64_t hits = 0;
  uint64_t misses = 0;
  uint64_t fills = 0;
  uint64_t invalidations = 0;
};

struct SlotSnapshotCacheLatencyStats {
  uint64_t calls = 0, ns = 0;
  uint64_t hit_calls = 0, hit_ns = 0;
  uint64_t miss_calls = 0, miss_ns = 0;
};

// Common point-cache directory for DART/SMART-equivalent charging:
//   logical content = owner/slot locator (8B) + record pointer (8B)
//   local metadata  = key hash/tag (8B) + publication state (8B)
// Every logical 16B entry therefore occupies one concrete 32B slot.  The
// index-specific adapter packs slot/epoch metadata into `metadata` and still
// performs trailing remote Slot/Header plus full-record-key validation.
class LastLevelSlotSnapshotCache {
 public:
  static constexpr size_t kLogicalContentBytes = 16;
  static constexpr size_t kEntryBytes = 32;
  static constexpr uint16_t kMaxMetadata = (1U << 15) - 1U;

  struct Hit {
    uint64_t state = 0;
    uint64_t tag = 0;
    uint64_t owner_raw = 0;
    uint64_t payload_raw = 0;
    uint16_t metadata = 0;
  };

  explicit LastLevelSlotSnapshotCache(size_t logical_bytes = 0,
                                     bool measure_lookup_latency = false)
      : slot_count_(logical_bytes / kLogicalContentBytes),
        measure_lookup_latency_(measure_lookup_latency) {
    if (slot_count_ != 0) slots_ = std::make_unique<Slot[]>(slot_count_);
  }

  LastLevelSlotSnapshotCache(const LastLevelSlotSnapshotCache&) = delete;
  LastLevelSlotSnapshotCache& operator=(
      const LastLevelSlotSnapshotCache&) = delete;

  [[nodiscard]] bool enabled() const noexcept { return slot_count_ != 0; }
  [[nodiscard]] size_t capacity() const noexcept { return slot_count_; }
  [[nodiscard]] size_t capacity_bytes() const noexcept {
    return slot_count_ * kLogicalContentBytes;
  }
  [[nodiscard]] size_t allocated_bytes() const noexcept {
    return slot_count_ * sizeof(Slot);
  }
  [[nodiscard]] size_t valid_size() const noexcept {
    return valid_size_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t used_bytes() const noexcept {
    return valid_size() * kLogicalContentBytes;
  }
  [[nodiscard]] size_t allocated_used_bytes() const noexcept {
    return valid_size() * sizeof(Slot);
  }

  [[nodiscard]] std::optional<Hit> find(uint64_t tag) const noexcept {
    stats_.searches.fetch_add(1, std::memory_order_relaxed);
    if (!enabled()) {
      stats_.misses.fetch_add(1, std::memory_order_relaxed);
      return std::nullopt;
    }
    const Slot& slot = slots_[slot_index(tag)];
    const uint64_t before = slot.state.load(std::memory_order_acquire);
    if ((before & kBusy) != 0 || (before & kValid) == 0) {
      stats_.misses.fetch_add(1, std::memory_order_relaxed);
      return std::nullopt;
    }
    Hit hit;
    hit.state = before;
    hit.tag = slot.tag.load(std::memory_order_relaxed);
    hit.owner_raw = slot.owner_raw.load(std::memory_order_relaxed);
    hit.payload_raw = slot.payload_raw.load(std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_acquire);
    const uint64_t after = slot.state.load(std::memory_order_relaxed);
    if (before != after || hit.tag != tag || hit.owner_raw == 0 ||
        hit.payload_raw == 0) {
      stats_.misses.fetch_add(1, std::memory_order_relaxed);
      return std::nullopt;
    }
    hit.metadata = static_cast<uint16_t>(
        (before & kMetadataMask) >> kMetadataShift);
    stats_.hits.fetch_add(1, std::memory_order_relaxed);
    return hit;
  }

  // Adapter key hashing and the synchronous core lookup only; no remote read
  // or trailing validation. Additional timing-counter updates are outside the
  // measured interval. Default callers retain the original un-timed find().
  template <typename HashKey>
  [[nodiscard]] std::optional<Hit> find_key(HashKey&& hash_key) const noexcept {
    if (!measure_lookup_latency_) return find(hash_key());
    const auto begin = std::chrono::steady_clock::now();
    auto hit = find(hash_key());
    const auto end = std::chrono::steady_clock::now();
    const auto ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count());
    latency_calls_.fetch_add(1, std::memory_order_relaxed);
    latency_ns_.fetch_add(ns, std::memory_order_relaxed);
    if (hit) {
      latency_hit_calls_.fetch_add(1, std::memory_order_relaxed);
      latency_hit_ns_.fetch_add(ns, std::memory_order_relaxed);
    } else {
      latency_miss_calls_.fetch_add(1, std::memory_order_relaxed);
      latency_miss_ns_.fetch_add(ns, std::memory_order_relaxed);
    }
    return hit;
  }

  // Read after joining workers, not a coherent concurrent snapshot.
  [[nodiscard]] SlotSnapshotCacheLatencyStats latency_stats() const noexcept {
    return {latency_calls_.load(std::memory_order_relaxed),
            latency_ns_.load(std::memory_order_relaxed),
            latency_hit_calls_.load(std::memory_order_relaxed),
            latency_hit_ns_.load(std::memory_order_relaxed),
            latency_miss_calls_.load(std::memory_order_relaxed),
            latency_miss_ns_.load(std::memory_order_relaxed)};
  }

  void print_latency_delta(std::ostream& out, std::string_view phase,
                           SlotSnapshotCacheLatencyStats before) const {
    const auto after = latency_stats();
    if (after.calls < before.calls || after.ns < before.ns ||
        after.hit_calls < before.hit_calls || after.hit_ns < before.hit_ns ||
        after.miss_calls < before.miss_calls || after.miss_ns < before.miss_ns)
      throw std::logic_error("common cache latency reset inside phase");
    out << "common_cache_latency phase=" << phase
        << " enabled=" << measure_lookup_latency_
        << " scope=key_hash_and_core_find remote_reads=0"
        << " lookup_calls=" << after.calls - before.calls
        << " lookup_ns=" << after.ns - before.ns
        << " hit_calls=" << after.hit_calls - before.hit_calls
        << " hit_ns=" << after.hit_ns - before.hit_ns
        << " miss_calls=" << after.miss_calls - before.miss_calls
        << " miss_ns=" << after.miss_ns - before.miss_ns
        << " cache_metadata_bytes=" << sizeof(*this) << '\n';
  }

  bool record(uint64_t tag, uint64_t owner_raw, uint64_t payload_raw,
              uint16_t metadata) noexcept {
    if (!enabled() || owner_raw == 0 || payload_raw == 0 ||
        metadata > kMaxMetadata) {
      return false;
    }
    Slot& slot = slots_[slot_index(tag)];
    uint64_t observed = slot.state.load(std::memory_order_acquire);
    if ((observed & kBusy) != 0 ||
        !slot.state.compare_exchange_strong(observed, observed | kBusy,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
      return false;
    }
    const bool replaced_valid = (observed & kValid) != 0;
    slot.tag.store(tag, std::memory_order_relaxed);
    slot.owner_raw.store(owner_raw, std::memory_order_relaxed);
    slot.payload_raw.store(payload_raw, std::memory_order_relaxed);
    slot.state.store(next_generation(observed) | kValid |
                         (static_cast<uint64_t>(metadata) << kMetadataShift),
                     std::memory_order_release);
    if (!replaced_valid) valid_size_.fetch_add(1, std::memory_order_relaxed);
    stats_.fills.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  bool invalidate(const Hit& hit) noexcept {
    if (!enabled() || (hit.state & kValid) == 0) return false;
    Slot& slot = slots_[slot_index(hit.tag)];
    uint64_t observed = hit.state;
    if ((observed & kBusy) != 0 ||
        !slot.state.compare_exchange_strong(observed, observed | kBusy,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
      return false;
    }
    if (slot.tag.load(std::memory_order_relaxed) != hit.tag ||
        slot.owner_raw.load(std::memory_order_relaxed) != hit.owner_raw ||
        slot.payload_raw.load(std::memory_order_relaxed) != hit.payload_raw) {
      slot.state.store(hit.state, std::memory_order_release);
      return false;
    }
    slot.owner_raw.store(0, std::memory_order_relaxed);
    slot.payload_raw.store(0, std::memory_order_relaxed);
    slot.state.store(next_generation(hit.state), std::memory_order_release);
    valid_size_.fetch_sub(1, std::memory_order_relaxed);
    stats_.invalidations.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  void clear_quiescent() noexcept {
    if (!enabled()) return;
    for (size_t i = 0; i < slot_count_; ++i) {
      Slot& slot = slots_[i];
      const uint64_t old = slot.state.load(std::memory_order_relaxed);
      slot.owner_raw.store(0, std::memory_order_relaxed);
      slot.payload_raw.store(0, std::memory_order_relaxed);
      slot.state.store(next_generation(old), std::memory_order_relaxed);
    }
    valid_size_.store(0, std::memory_order_relaxed);
  }

  [[nodiscard]] SlotSnapshotCacheStats stats() const noexcept {
    return SlotSnapshotCacheStats{
        stats_.searches.load(std::memory_order_relaxed),
        stats_.hits.load(std::memory_order_relaxed),
        stats_.misses.load(std::memory_order_relaxed),
        stats_.fills.load(std::memory_order_relaxed),
        stats_.invalidations.load(std::memory_order_relaxed)};
  }

  void reset_stats_quiescent() noexcept {
    stats_.searches.store(0, std::memory_order_relaxed);
    stats_.hits.store(0, std::memory_order_relaxed);
    stats_.misses.store(0, std::memory_order_relaxed);
    stats_.fills.store(0, std::memory_order_relaxed);
    stats_.invalidations.store(0, std::memory_order_relaxed);
    latency_calls_.store(0, std::memory_order_relaxed);
    latency_ns_.store(0, std::memory_order_relaxed);
    latency_hit_calls_.store(0, std::memory_order_relaxed);
    latency_hit_ns_.store(0, std::memory_order_relaxed);
    latency_miss_calls_.store(0, std::memory_order_relaxed);
    latency_miss_ns_.store(0, std::memory_order_relaxed);
  }

  static constexpr uint32_t trailing_validation_stages(
      uint8_t record_mem_id, uint8_t owner_mem_id) noexcept {
    return record_mem_id == owner_mem_id ? 1U : 2U;
  }

 private:
  struct alignas(32) Slot {
    std::atomic<uint64_t> state{0};
    std::atomic<uint64_t> tag{0};
    std::atomic<uint64_t> owner_raw{0};
    std::atomic<uint64_t> payload_raw{0};
  };
  static_assert(sizeof(Slot) == kEntryBytes);

  struct AtomicStats {
    mutable std::atomic<uint64_t> searches{0};
    mutable std::atomic<uint64_t> hits{0};
    mutable std::atomic<uint64_t> misses{0};
    std::atomic<uint64_t> fills{0};
    std::atomic<uint64_t> invalidations{0};
  };

  static constexpr uint64_t kValid = 1;
  static constexpr uint64_t kMetadataShift = 1;
  static constexpr uint64_t kMetadataMask =
      static_cast<uint64_t>(kMaxMetadata) << kMetadataShift;
  static constexpr uint64_t kGenerationIncrement = 1ULL << 16;
  static constexpr uint64_t kBusy = 1ULL << 63;
  static constexpr uint64_t kGenerationMask =
      ~(kBusy | kValid | kMetadataMask);

  [[nodiscard]] size_t slot_index(uint64_t tag) const noexcept {
    return static_cast<size_t>(tag % slot_count_);
  }
  static uint64_t next_generation(uint64_t state) noexcept {
    return ((state & kGenerationMask) + kGenerationIncrement) &
           kGenerationMask;
  }

  size_t slot_count_ = 0;
  std::unique_ptr<Slot[]> slots_;
  std::atomic<size_t> valid_size_{0};
  AtomicStats stats_;
  const bool measure_lookup_latency_;
  mutable std::atomic<uint64_t> latency_calls_{0}, latency_ns_{0};
  mutable std::atomic<uint64_t> latency_hit_calls_{0}, latency_hit_ns_{0};
  mutable std::atomic<uint64_t> latency_miss_calls_{0}, latency_miss_ns_{0};
};

}  // namespace dmindex::cache
