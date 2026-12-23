#pragma once

#include "mart_common/varlen_kv.h"
#include "smart/smart_types.h"

#include "r_addr.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace smart_index {

// A deliberately simple cache used for the SMART/DART cache ablation.
//
// Every physical slot is exactly 32 bytes, matching DartIndexCache::Slot.  A
// slot stores one routing-prefix tag, the remote parent-entry address and its
// child entry snapshot.  Exact-only mode stores leaves; hybrid mode splits the
// same logical byte budget between exact leaves and internal-prefix starts.
// As in DartIndexCache, one cached entry is charged 16 bytes of benchmark
// content (remote slot address + child entry); the direct-map tag/state storage
// is reported separately as physical allocation. Both are hints: callers still
// validate the remote leaf/node and reverse pointer.
struct SmartFixedEntryCacheRecord {
  uint64_t tag = 0;
  r_addr ptr_to_entry = r_addr::Null();
  SmartInternalEntry entry;
  uint64_t state = 0;
  // For an internal entry, depth is the number of routing bytes consumed
  // before entering that node. SMART node headers are 1-based, so the remote
  // node depth is prefix depth + 1. Leaf entries retain full-key depth.
  uint8_t depth = 0;

  [[nodiscard]] uint32_t start_depth() const noexcept {
    return entry.is_leaf() ? depth : static_cast<uint32_t>(depth) + 1;
  }
};

// One logical fixed-cache lookup hashes the routing key once, checks at most
// one exact-leaf slot, then (hybrid mode only) probes internal-prefix slots
// from deepest to shallowest.  Keeping these counters outside the cache entry
// makes the local CPU path visible without changing its 32-byte layout.
struct SmartFixedEntryCacheLookupMetrics {
  uint64_t routing_bytes = 0;
  uint64_t exact_slot_checks = 0;
  uint64_t internal_slot_checks = 0;
  uint64_t internal_fallback_steps = 0;
};

class SmartFixedEntryCache {
public:
  explicit SmartFixedEntryCache(uint64_t capacity_bytes = 0,
                                bool hybrid = false, bool prefix_only = false) {
    reset(capacity_bytes, hybrid, prefix_only);
  }

  SmartFixedEntryCache(const SmartFixedEntryCache &) = delete;
  SmartFixedEntryCache &operator=(const SmartFixedEntryCache &) = delete;

  void reset(uint64_t capacity_bytes, bool hybrid = false,
             bool prefix_only = false) {
    hybrid_ = hybrid && !prefix_only;
    prefix_only_ = prefix_only;
    const size_t slot_count =
        static_cast<size_t>(capacity_bytes / kEntryContentBytes);
    const size_t leaf_count = prefix_only ? 0 : (hybrid ? slot_count / 2 : slot_count);
    const size_t internal_count = slot_count - leaf_count;
    std::vector<Slot>(leaf_count).swap(leaf_slots_);
    std::vector<Slot>(internal_count).swap(internal_slots_);
    valid_entries_.store(0, std::memory_order_relaxed);
  }

  void clear() noexcept {
    clear_slots(leaf_slots_);
    clear_slots(internal_slots_);
    valid_entries_.store(0, std::memory_order_relaxed);
  }

  [[nodiscard]] bool enabled() const noexcept {
    return !leaf_slots_.empty() || !internal_slots_.empty();
  }
  [[nodiscard]] bool hybrid() const noexcept { return hybrid_; }
  [[nodiscard]] bool prefix_only() const noexcept { return prefix_only_; }
  [[nodiscard]] bool internal_enabled() const noexcept { return !internal_slots_.empty(); }
  [[nodiscard]] uint64_t capacity_bytes() const noexcept {
    return static_cast<uint64_t>(leaf_slots_.size() + internal_slots_.size()) *
           kEntryContentBytes;
  }
  [[nodiscard]] uint64_t allocated_bytes() const noexcept {
    return static_cast<uint64_t>(leaf_slots_.size() + internal_slots_.size()) *
           sizeof(Slot);
  }
  [[nodiscard]] uint64_t used_bytes() const noexcept {
    return valid_entries_.load(std::memory_order_relaxed) *
           kEntryContentBytes;
  }
  [[nodiscard]] uint64_t allocated_used_bytes() const noexcept {
    return valid_entries_.load(std::memory_order_relaxed) * sizeof(Slot);
  }
  [[nodiscard]] uint64_t valid_entries() const noexcept {
    return valid_entries_.load(std::memory_order_relaxed);
  }

  // node_depth is the 1-based SMART header depth at which entry is consumed.
  // An internal cache tag uses node_depth - 1 routing bytes: those are exactly
  // the bytes already consumed before entering this node. A leaf uses the
  // complete escaped key automatically.
  void record(mart::Key key, r_addr ptr_to_entry, SmartInternalEntry entry,
              uint32_t node_depth = 0) noexcept {
    auto &slots = entry.is_leaf() ? leaf_slots_ : internal_slots_;
    if (slots.empty() || ptr_to_entry == r_addr::Null() || entry.is_null()) {
      return;
    }

    std::array<uint64_t, kMaxDepth + 1> prefix_tags{};
    const uint8_t max_depth = build_prefix_tags(key, prefix_tags);
    const uint32_t internal_prefix_depth = node_depth == 0 ? 0 : node_depth - 1;
    // Never re-label a deeper node with a truncated prefix depth.
    if (!entry.is_leaf() && internal_prefix_depth > max_depth) return;
    const uint8_t record_depth = entry.is_leaf()
        ? max_depth : static_cast<uint8_t>(internal_prefix_depth);
    if (record_depth == 0) return;
    const uint64_t tag = prefix_tags[record_depth];
    Slot &slot = slots[slot_index(tag, record_depth, slots.size())];
    uint64_t observed = slot.state.load(std::memory_order_acquire);
    if ((observed & kBusyState) != 0) {
      return;
    }
    if ((observed & kDepthMask) == record_depth &&
        slot.tag.load(std::memory_order_relaxed) == tag &&
        slot.ptr_to_entry.load(std::memory_order_relaxed) ==
            ptr_to_entry.to_u64() &&
        slot.entry_raw.load(std::memory_order_relaxed) == entry.raw() &&
        slot.state.load(std::memory_order_acquire) == observed) {
      return;
    }
    if (!slot.state.compare_exchange_strong(observed, observed | kBusyState,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
      return;
    }

    const bool replaced_valid =
        slot.tag.load(std::memory_order_relaxed) != kEmptyTag;
    slot.tag.store(tag, std::memory_order_relaxed);
    slot.ptr_to_entry.store(ptr_to_entry.to_u64(),
                            std::memory_order_relaxed);
    slot.entry_raw.store(entry.raw(), std::memory_order_relaxed);
    slot.state.store(next_version(observed) | record_depth,
                     std::memory_order_release);
    if (!replaced_valid) {
      valid_entries_.fetch_add(1, std::memory_order_relaxed);
    }
  }

  [[nodiscard]] bool find(mart::Key key,
                          SmartFixedEntryCacheRecord &out,
                          SmartFixedEntryCacheLookupMetrics *metrics =
                              nullptr) const noexcept {
    std::array<uint64_t, kMaxDepth + 1> prefix_tags{};
    const uint8_t max_depth = build_prefix_tags(key, prefix_tags);
    if (metrics != nullptr) metrics->routing_bytes += max_depth;
    return find_exact_with_tags(prefix_tags, max_depth, out, metrics) ||
           find_internal_with_tags(prefix_tags, max_depth, out, metrics);
  }

  [[nodiscard]] bool find_exact(
      mart::Key key, SmartFixedEntryCacheRecord &out) const noexcept {
    std::array<uint64_t, kMaxDepth + 1> prefix_tags{};
    const uint8_t max_depth = build_prefix_tags(key, prefix_tags);
    return find_exact_with_tags(prefix_tags, max_depth, out);
  }

  [[nodiscard]] bool find_internal(
      mart::Key key, SmartFixedEntryCacheRecord &out) const noexcept {
    std::array<uint64_t, kMaxDepth + 1> prefix_tags{};
    const uint8_t max_depth = build_prefix_tags(key, prefix_tags);
    return find_internal_with_tags(prefix_tags, max_depth, out);
  }

  // Emit enclosing cached scopes shallow-to-deep. A Scan LIFO stack then
  // visits the deepest scope first, retaining each ancestor's equality path
  // before its right siblings. No per-entry metadata or second vector.
  template <class Visitor>
  size_t visit_internal_ancestors(mart::Key key, Visitor &&visit) const {
    if (internal_slots_.empty()) return 0;
    std::array<uint64_t, kMaxDepth + 1> tags{};
    const uint8_t max_depth = build_prefix_tags(key, tags);
    size_t count = 0;
    for (uint32_t depth = 1; depth <= max_depth; ++depth) {
      SmartFixedEntryCacheRecord hit;
      if (find_slot(internal_slots_, tags[depth],
                    static_cast<uint8_t>(depth), false, hit)) {
        visit(hit);
        ++count;
      }
    }
    return count;
  }

  bool invalidate(const SmartFixedEntryCacheRecord &record) noexcept {
    if (record.tag == kEmptyTag) {
      return false;
    }
    auto &slots = record.entry.is_leaf() ? leaf_slots_ : internal_slots_;
    if (slots.empty() || record.depth == 0) return false;
    Slot &slot = slots[slot_index(record.tag, record.depth, slots.size())];
    uint64_t observed = record.state;
    if ((observed & kBusyState) != 0 ||
        !slot.state.compare_exchange_strong(observed, observed | kBusyState,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
      return false;
    }
    if (slot.tag.load(std::memory_order_relaxed) != record.tag ||
        slot.ptr_to_entry.load(std::memory_order_relaxed) !=
            record.ptr_to_entry.to_u64() ||
        slot.entry_raw.load(std::memory_order_relaxed) != record.entry.raw()) {
      slot.state.store(record.state, std::memory_order_release);
      return false;
    }

    slot.ptr_to_entry.store(0, std::memory_order_relaxed);
    slot.entry_raw.store(0, std::memory_order_relaxed);
    slot.tag.store(kEmptyTag, std::memory_order_relaxed);
    slot.state.store(next_version(record.state), std::memory_order_release);
    valid_entries_.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

private:
  struct Slot {
    std::atomic<uint64_t> tag{0};
    std::atomic<uint64_t> ptr_to_entry{0};
    std::atomic<uint64_t> entry_raw{0};
    std::atomic<uint64_t> state{0};
  };
  static_assert(sizeof(Slot) == 32,
                "SMART/DART cache ablation requires 32-byte slots");

  static constexpr uint64_t kEntryContentBytes = sizeof(uint64_t) * 2;
  static constexpr uint64_t kEmptyTag = 0;
  static constexpr uint64_t kBusyState = uint64_t{1} << 63;
  static constexpr uint64_t kDepthMask = 0xff;
  static constexpr uint64_t kVersionMask = ~(kBusyState | kDepthMask);
  static constexpr uint64_t kVersionIncrement = uint64_t{1} << 8;
  static constexpr uint32_t kMaxDepth = 255;

  static void clear_slots(std::vector<Slot> &slots) noexcept {
    for (Slot &slot : slots) {
      slot.ptr_to_entry.store(0, std::memory_order_relaxed);
      slot.entry_raw.store(0, std::memory_order_relaxed);
      slot.tag.store(kEmptyTag, std::memory_order_relaxed);
      slot.state.store(0, std::memory_order_release);
    }
  }

  [[nodiscard]] static uint64_t finalize_tag(uint64_t hash,
                                             uint8_t depth) noexcept {
    hash ^= static_cast<uint64_t>(depth) * 0x9e3779b97f4a7c15ULL;
    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    hash *= 0xc4ceb9fe1a85ec53ULL;
    hash ^= hash >> 33;
    return hash == kEmptyTag ? 1 : hash;
  }

  [[nodiscard]] static uint8_t build_prefix_tags(
      mart::Key key,
      std::array<uint64_t, kMaxDepth + 1> &tags) noexcept {
    constexpr uint64_t kFnvOffset = 0xcbf29ce484222325ULL;
    constexpr uint64_t kFnvPrime = 0x100000001b3ULL;
    uint64_t hash = kFnvOffset;
    uint32_t depth = 0;
    auto emit = [&](uint8_t partial) {
      if (depth == kMaxDepth) return;
      hash ^= static_cast<uint64_t>(partial);
      hash *= kFnvPrime;
      ++depth;
      tags[depth] = finalize_tag(hash, static_cast<uint8_t>(depth));
    };

    // Hash the same escaped routing bytes as smart_key_partial(), but emit
    // them in one pass. Calling smart_key_partial(key, depth) for every depth
    // rescans the raw key from byte zero and makes a full-key lookup O(L^2).
    for (uint64_t i = 0; i < key.len; ++i) {
      const auto byte = static_cast<uint8_t>(key.data[i]);
      if (byte <= 1) {
        emit(1);
        emit(static_cast<uint8_t>(byte + 1));
      } else {
        emit(byte);
      }
    }
    // The terminal symbol makes prefix keys ("a" versus "ab") distinct and
    // matches smart_key_partial()'s 1-based routing alphabet.
    emit(0);
    return static_cast<uint8_t>(depth);
  }

  [[nodiscard]] static size_t slot_index(uint64_t tag, uint8_t depth,
                                         size_t slot_count) noexcept {
    return static_cast<size_t>((tag ^ (static_cast<uint64_t>(depth) << 56)) %
                               slot_count);
  }

  [[nodiscard]] static uint64_t next_version(uint64_t state) noexcept {
    return ((state & kVersionMask) + kVersionIncrement) & kVersionMask;
  }

  [[nodiscard]] bool find_exact_with_tags(
      const std::array<uint64_t, kMaxDepth + 1> &tags, uint8_t max_depth,
      SmartFixedEntryCacheRecord &out,
      SmartFixedEntryCacheLookupMetrics *metrics = nullptr) const noexcept {
    if (!leaf_slots_.empty() && metrics != nullptr) {
      ++metrics->exact_slot_checks;
    }
    return find_slot(leaf_slots_, tags[max_depth], max_depth, true, out);
  }

  [[nodiscard]] bool find_internal_with_tags(
      const std::array<uint64_t, kMaxDepth + 1> &tags, uint8_t max_depth,
      SmartFixedEntryCacheRecord &out,
      SmartFixedEntryCacheLookupMetrics *metrics = nullptr) const noexcept {
    if (internal_slots_.empty()) return false;
    uint64_t checks = 0;
    for (uint32_t depth = max_depth; depth > 0; --depth) {
      ++checks;
      if (metrics != nullptr) ++metrics->internal_slot_checks;
      if (find_slot(internal_slots_, tags[depth],
                    static_cast<uint8_t>(depth), false, out)) {
        if (metrics != nullptr) {
          metrics->internal_fallback_steps += checks - 1;
        }
        return true;
      }
    }
    if (metrics != nullptr) metrics->internal_fallback_steps += checks;
    return false;
  }

  [[nodiscard]] static bool find_slot(
      const std::vector<Slot> &slots, uint64_t tag, uint8_t depth,
      bool expect_leaf, SmartFixedEntryCacheRecord &out) noexcept {
    if (slots.empty() || depth == 0) return false;
    const Slot &slot = slots[slot_index(tag, depth, slots.size())];
    const uint64_t before = slot.state.load(std::memory_order_acquire);
    if ((before & kBusyState) != 0 || (before & kDepthMask) != depth) {
      return false;
    }
    const uint64_t cached_tag = slot.tag.load(std::memory_order_relaxed);
    const uint64_t ptr_raw = slot.ptr_to_entry.load(std::memory_order_relaxed);
    const uint64_t entry_raw = slot.entry_raw.load(std::memory_order_relaxed);
    if (slot.state.load(std::memory_order_acquire) != before ||
        cached_tag != tag || ptr_raw == 0) {
      return false;
    }
    const SmartInternalEntry entry = SmartInternalEntry::from_raw(entry_raw);
    if (entry.is_null() || entry.is_leaf() != expect_leaf) return false;
    out.tag = tag;
    out.ptr_to_entry = r_addr(ptr_raw);
    out.entry = entry;
    out.state = before;
    out.depth = depth;
    return true;
  }

  std::vector<Slot> leaf_slots_;
  std::vector<Slot> internal_slots_;
  bool hybrid_ = false;
  bool prefix_only_ = false;
  std::atomic<uint64_t> valid_entries_{0};
};

} // namespace smart_index
